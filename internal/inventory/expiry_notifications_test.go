package inventory

import (
	"context"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
)

func TestExpiryWorkerSchedulesExistingHold(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	store := newMemoryStore()
	now := time.Now()
	if err := store.saveHold("A11", seatHold{id: "booked", expiresAt: now.Add(-time.Minute), booked: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.saveHold("A12", seatHold{id: "active", expiresAt: now.Add(150 * time.Millisecond)}); err != nil {
		t.Fatal(err)
	}

	session := newServer("demo", []string{"A11", "A12"}, time.Now, store)
	events, unsubscribe := session.changes.Subscribe()
	defer unsubscribe()

	done := make(chan struct{})
	go func() {
		defer close(done)

		session.runExpiryNotifications(ctx)
	}()

	select {
	case <-events:
	case <-ctx.Done():
		t.Fatal("no invalidation at the existing hold's expiry")
	}

	snapshot, err := session.ListSeats(ctx, &inventoryv1.ListSeatsRequest{SessionId: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	if seats := snapshot.GetSeats(); len(seats) != 2 ||
		seats[0].GetState() != inventoryv1.SeatState_SEAT_STATE_BOOKED ||
		seats[1].GetState() != inventoryv1.SeatState_SEAT_STATE_AVAILABLE {
		t.Fatalf("expiry invalidation returned unexpected seats: %v", seats)
	}

	select {
	case <-events:
		t.Fatal("the same expiry was published twice")
	case <-time.After(30 * time.Millisecond):
	}

	cancel()
	<-done
}
