package inventory_test

import (
	"context"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"example.com/seat-reservation/internal/inventory"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestWatchSeatChangesReportsCommittedMutations(t *testing.T) {
	service := inventory.NewSessionServer(inventory.NewServer("demo", []string{"A11", "A12"}))
	client := newClientForServer(t, service)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	stream, err := client.WatchSeatChanges(ctx, &inventoryv1.WatchSeatChangesRequest{SessionId: "demo"})
	if err != nil {
		t.Fatal(err)
	}

	expect := func(want inventoryv1.SeatState) {
		t.Helper()

		if _, err := stream.Recv(); err != nil {
			t.Fatalf("waiting for a seat change: %v", err)
		}
		seats, err := client.ListSeats(ctx, &inventoryv1.ListSeatsRequest{SessionId: "demo"})
		if err != nil {
			t.Fatal(err)
		}

		assertSeatMap(t, seats, want)
	}

	expect(inventoryv1.SeatState_SEAT_STATE_AVAILABLE)
	first := holdA12(t, ctx, client, "first")
	expect(inventoryv1.SeatState_SEAT_STATE_HELD)

	if _, err := client.ReleaseHold(ctx, &inventoryv1.ReleaseHoldRequest{
		SessionId: "demo", SeatId: "A12", HoldId: first.GetHoldId(),
	}); err != nil {
		t.Fatal(err)
	}
	expect(inventoryv1.SeatState_SEAT_STATE_AVAILABLE)

	second := holdA12(t, ctx, client, "second")
	expect(inventoryv1.SeatState_SEAT_STATE_HELD)
	if _, err := client.ConfirmSeat(ctx, &inventoryv1.ConfirmSeatRequest{
		SessionId: "demo", SeatId: "A12", HoldId: second.GetHoldId(),
	}); err != nil {
		t.Fatal(err)
	}
	expect(inventoryv1.SeatState_SEAT_STATE_BOOKED)

	unknown, err := client.WatchSeatChanges(ctx, &inventoryv1.WatchSeatChangesRequest{SessionId: "missing"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := unknown.Recv(); status.Code(err) != codes.NotFound {
		t.Fatalf("watch an unknown session: got %v; want NotFound", err)
	}
}
