package gateway

import (
	"context"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
)

const minWatchBackoff = 250 * time.Millisecond
const maxWatchBackoff = 5 * time.Second

func watchSeatChanges(ctx context.Context, inventory inventoryv1.SeatInventoryServiceClient, hub *SeatUpdates) {
	backoff := minWatchBackoff
	for ctx.Err() == nil {
		if forwardSeatChanges(ctx, inventory, hub) {
			backoff = minWatchBackoff
		}

		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff = min(backoff*2, maxWatchBackoff)
	}
}

// forwardSeatChanges reports whether the stream ever became ready. The first
// message also invalidates browser snapshots after reconnect.
func forwardSeatChanges(ctx context.Context, inventory inventoryv1.SeatInventoryServiceClient, hub *SeatUpdates) bool {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	stream, err := inventory.WatchSeatChanges(ctx, &inventoryv1.WatchSeatChangesRequest{SessionId: hub.sessionID})
	if err != nil {
		return false
	}

	received := false
	for {
		if _, err := stream.Recv(); err != nil {
			return received
		}

		received = true
		hub.Notify()
	}
}
