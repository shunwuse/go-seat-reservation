package reservation_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/inventory"
	"example.com/seat-reservation/internal/reservation"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestRecoverPendingHoldAfterReservationRestart(t *testing.T) {
	cfg := newReservationTestDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := pgxpool.NewWithConfig(ctx, cfg.Copy())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	seats := inventory.NewServerWithClock("demo", []string{"A12"}, func() time.Time {
		return time.Now().Truncate(time.Microsecond)
	})
	var dropResponses atomic.Bool
	dropResponses.Store(true)
	type completedHold struct {
		operationID string
		response    *inventoryv1.HoldSeatResponse
	}
	completed := make(chan completedHold, 1)
	inventoryConn := newConn(t, func(server *grpc.Server) {
		inventoryv1.RegisterSeatInventoryServiceServer(server, &inventoryWithHoldHandler{
			SeatInventoryServiceServer: seats,
			hold: func(ctx context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
				response, err := seats.HoldSeat(ctx, req)
				if err != nil || !dropResponses.Load() {
					return response, err
				}
				select {
				case completed <- completedHold{operationID: req.GetOperationId(), response: response}:
				default:
				}
				return nil, status.Error(codes.Unavailable, "injected lost hold response")
			},
		})
	})
	inventoryClient := inventoryv1.NewSeatInventoryServiceClient(inventoryConn)
	if !t.Run("hold succeeds but the result is lost", func(t *testing.T) {
		client := newPostgresReservationClient(t, ctx, cfg.Copy(), inventoryClient)
		_, err := client.CreateReservation(ctx, &reservationv1.CreateReservationRequest{
			SessionId: "demo", SeatId: "A12", CustomerId: "alice",
		})
		if got := status.Code(err); got != codes.Unavailable {
			t.Fatalf("create returned %v; want Unavailable", err)
		}
		assertSeatState(t, ctx, inventoryClient, inventoryv1.SeatState_SEAT_STATE_HELD)
	}) {
		return
	}

	var original completedHold
	select {
	case original = <-completed:
	default:
		t.Fatal("Inventory did not hold a seat before losing its response")
	}
	var pendingID string
	if err := pool.QueryRow(ctx, `SELECT reservation_id FROM reservation_hold_intents`).Scan(&pendingID); err != nil {
		t.Fatalf("read pending intent before restart: %v", err)
	}
	if pendingID == "" || pendingID != original.operationID {
		t.Fatalf("pending intent ID = %q; want operation ID %q", pendingID, original.operationID)
	}

	t.Run("restart recovers the original hold", func(t *testing.T) {
		dropResponses.Store(false)
		newPool, err := pgxpool.NewWithConfig(ctx, cfg.Copy())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(newPool.Close)
		service := reservation.NewPostgresServer(inventoryClient, newPool)
		if err := service.RecoverPendingHolds(ctx); err != nil {
			t.Fatalf("recover pending holds: %v", err)
		}
		conn := newConn(t, func(server *grpc.Server) {
			reservationv1.RegisterReservationServiceServer(server, service)
		})
		client := reservationv1.NewReservationServiceClient(conn)
		response, err := client.GetReservation(ctx, &reservationv1.GetReservationRequest{
			ReservationId: pendingID, CustomerId: "alice",
		})
		if err != nil {
			t.Fatalf("get recovered reservation: %v", err)
		}
		recovered := response.GetReservation()
		if recovered.GetState() != reservationv1.ReservationState_RESERVATION_STATE_HELD ||
			!proto.Equal(recovered.GetExpiresAt(), original.response.GetExpiresAt()) {
			t.Fatalf("recovered reservation = %v; want HELD with the original expiry", recovered)
		}

		var holdID string
		var pending bool
		if err := pool.QueryRow(ctx, `
			SELECT hold_id, EXISTS (SELECT 1 FROM reservation_hold_intents WHERE reservation_id = $1)
			FROM reservations WHERE reservation_id = $1
		`, pendingID).Scan(&holdID, &pending); err != nil {
			t.Fatalf("read recovered reservation: %v", err)
		}
		if holdID != original.response.GetHoldId() || pending {
			t.Fatalf("hold ID = %q, pending = %t; want original hold %q and no pending intent", holdID, pending, original.response.GetHoldId())
		}
	})
}
