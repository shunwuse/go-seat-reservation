package reservation_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/inventory"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestCreateReservationRecoversFromHoldResponseTimeout(t *testing.T) {
	seats := inventory.NewServer("demo", []string{"A12"})
	var calls atomic.Int32
	type attempt struct {
		operationID string
		response    *inventoryv1.HoldSeatResponse
	}
	observed := make(chan attempt, 2)
	client, inventoryClient := newClientsForInventory(t, &inventoryWithHoldHandler{
		SeatInventoryServiceServer: seats,
		hold: func(ctx context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
			n := calls.Add(1)
			response, err := seats.HoldSeat(ctx, req)
			if err != nil {
				return nil, err
			}
			if n <= 2 {
				observed <- attempt{operationID: req.GetOperationId(), response: response}
			}
			if n == 1 {
				// Inventory has committed the hold; withhold its response until the attempt expires.
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			return response, nil
		},
	})

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	created, err := client.CreateReservation(ctx, &reservationv1.CreateReservationRequest{
		SessionId: "demo", SeatId: "A12", CustomerId: "alice",
	})
	if err != nil {
		t.Fatalf("create reservation after the lost response: %v", err)
	}
	if got := calls.Load(); got != 2 || len(observed) != 2 {
		t.Fatalf("got %d downstream attempts and %d recorded responses; want two attempts with a result for each", got, len(observed))
	}
	first, retry := <-observed, <-observed
	if first.operationID == "" || retry.operationID != first.operationID {
		t.Fatalf("operation IDs differ or are missing: first %q, retry %q", first.operationID, retry.operationID)
	}
	if first.response.GetHoldId() == "" || !proto.Equal(first.response, retry.response) {
		t.Fatalf("retry returned %v; want the original hold %v", retry.response, first.response)
	}
	if r := created.GetReservation(); r.GetReservationId() == "" || r.GetState() != reservationv1.ReservationState_RESERVATION_STATE_HELD ||
		!proto.Equal(r.GetExpiresAt(), first.response.GetExpiresAt()) {
		t.Fatalf("unexpected reservation after retry: %v", r)
	}
	assertSeatState(t, ctx, inventoryClient, inventoryv1.SeatState_SEAT_STATE_HELD)
}

func TestCreateReservationBoundsHoldAttempts(t *testing.T) {
	for _, tt := range []struct {
		name         string
		code         codes.Code
		wantAttempts int32
	}{
		{"unavailable stops after one retry", codes.Unavailable, 2},
		{"seat conflict is not retried", codes.FailedPrecondition, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var calls atomic.Int32
			client, _ := newClientsForInventory(t, &inventoryWithHoldHandler{
				SeatInventoryServiceServer: inventory.NewServer("demo", []string{"A12"}),
				hold: func(context.Context, *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
					calls.Add(1)
					return nil, status.Error(tt.code, "injected hold error")
				},
			})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			_, err := client.CreateReservation(ctx, &reservationv1.CreateReservationRequest{
				SessionId: "demo", SeatId: "A12", CustomerId: "alice",
			})
			if got := status.Code(err); got != tt.code {
				t.Fatalf("create returned %s; want %s", got, tt.code)
			}
			if got := calls.Load(); got != tt.wantAttempts {
				t.Fatalf("got %d downstream attempts; want %d", got, tt.wantAttempts)
			}
		})
	}
}

type inventoryWithHoldHandler struct {
	inventoryv1.SeatInventoryServiceServer
	hold func(context.Context, *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error)
}

func (s *inventoryWithHoldHandler) HoldSeat(ctx context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
	return s.hold(ctx, req)
}
