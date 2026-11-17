package gateway

import (
	"context"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"example.com/seat-reservation/internal/inventory"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSeatPollerInvalidatesOnChangeAndRecovery(t *testing.T) {
	now := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	seats := inventory.NewServerWithClock("demo", []string{"A12"}, func() time.Time { return now })
	hub := NewSeatUpdates("demo")
	updates, unsubscribe := hub.subscribe()
	defer unsubscribe()
	unavailable := false
	poller := seatPoller{hub: hub, inventory: seatReader{list: func(ctx context.Context, req *inventoryv1.ListSeatsRequest) (*inventoryv1.ListSeatsResponse, error) {
		if unavailable {
			return nil, status.Error(codes.Unavailable, "injected outage")
		}
		return seats.ListSeats(ctx, req)
	}}}
	poll := func(want bool) {
		t.Helper()
		poller.pollOnce(t.Context())
		got := false
		select {
		case <-updates:
			got = true
		default:
		}
		if got != want {
			t.Fatalf("notified = %t; want %t", got, want)
		}
	}

	poll(true) // First snapshot may be newer than the browser's initial read.
	poll(false)
	held, err := seats.HoldSeat(t.Context(), &inventoryv1.HoldSeatRequest{SessionId: "demo", SeatId: "A12"})
	if err != nil {
		t.Fatal(err)
	}
	poll(true)
	poll(false)
	now = held.GetExpiresAt().AsTime()
	poll(true) // Expiry is detected with no mutation from a browser.
	poll(false)

	unavailable = true
	poll(false)
	unavailable = false
	poll(true) // Resync even if the first recovered snapshot is unchanged.
	poll(false)
}

type seatReader struct {
	inventoryv1.SeatInventoryServiceClient
	list func(context.Context, *inventoryv1.ListSeatsRequest) (*inventoryv1.ListSeatsResponse, error)
}

func (s seatReader) ListSeats(ctx context.Context, req *inventoryv1.ListSeatsRequest, _ ...grpc.CallOption) (*inventoryv1.ListSeatsResponse, error) {
	return s.list(ctx, req)
}
