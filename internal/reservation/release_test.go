package reservation_test

import (
	"context"
	"sync/atomic"
	"testing"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/inventory"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestReleaseReservationRecoversLostResponse(t *testing.T) {
	service := &lostReleaseResponse{SeatInventoryServiceServer: inventory.NewServer("demo", []string{"A12"})}
	client, seats := newClientsForInventory(t, service)
	ctx := t.Context()

	alice := reserveFor(t, client, "alice")
	req := &reservationv1.ReleaseReservationHoldRequest{ReservationId: alice, CustomerId: "bob"}
	if _, err := client.ReleaseReservationHold(ctx, req); status.Code(err) != codes.NotFound {
		t.Fatalf("release as another customer: got %v; want NotFound", err)
	}
	assertSeatState(t, ctx, seats, inventoryv1.SeatState_SEAT_STATE_HELD)

	req.CustomerId = "alice"
	if _, err := client.ReleaseReservationHold(ctx, req); status.Code(err) != codes.Unavailable {
		t.Fatalf("release with lost response: got %v; want Unavailable", err)
	}
	assertSeatState(t, ctx, seats, inventoryv1.SeatState_SEAT_STATE_AVAILABLE)

	bob := reserveFor(t, client, "bob")
	for range 2 {
		res, err := client.ReleaseReservationHold(ctx, req)
		if err != nil || res.GetReservation().GetState() != reservationv1.ReservationState_RESERVATION_STATE_RELEASED {
			t.Fatalf("repeat Alice's release: got (%v, %v); want RELEASED", res, err)
		}
	}
	assertSeatState(t, ctx, seats, inventoryv1.SeatState_SEAT_STATE_HELD)

	_, err := client.ConfirmReservation(ctx, &reservationv1.ConfirmReservationRequest{ReservationId: alice, CustomerId: "alice"})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("confirm released hold: got %v; want FailedPrecondition", err)
	}
	if _, err := client.ConfirmReservation(ctx, &reservationv1.ConfirmReservationRequest{ReservationId: bob, CustomerId: "bob"}); err != nil {
		t.Fatalf("confirm Bob's replacement hold: %v", err)
	}
	_, err = client.ReleaseReservationHold(ctx, &reservationv1.ReleaseReservationHoldRequest{ReservationId: bob, CustomerId: "bob"})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("release confirmed reservation: got %v; want FailedPrecondition", err)
	}
	assertSeatState(t, ctx, seats, inventoryv1.SeatState_SEAT_STATE_BOOKED)
}

func reserveFor(t *testing.T, client reservationv1.ReservationServiceClient, customerID string) string {
	t.Helper()

	res, err := client.CreateReservation(t.Context(), &reservationv1.CreateReservationRequest{
		SessionId: "demo", SeatId: "A12", CustomerId: customerID,
	})
	if err != nil {
		t.Fatalf("hold A12 for %s: %v", customerID, err)
	}

	return res.GetReservation().GetReservationId()
}

type lostReleaseResponse struct {
	inventoryv1.SeatInventoryServiceServer
	lost atomic.Bool
}

func (s *lostReleaseResponse) ReleaseHold(ctx context.Context, req *inventoryv1.ReleaseHoldRequest) (*inventoryv1.ReleaseHoldResponse, error) {
	res, err := s.SeatInventoryServiceServer.ReleaseHold(ctx, req)
	if err == nil && !s.lost.Swap(true) {
		return nil, status.Error(codes.Unavailable, "release response lost")
	}

	return res, err
}
