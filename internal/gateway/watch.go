package gateway

import (
	"context"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"google.golang.org/grpc"
)

const minWatchBackoff = 250 * time.Millisecond
const maxWatchBackoff = 5 * time.Second

func watchSeatChanges(ctx context.Context, inventory inventoryv1.SeatInventoryServiceClient, hub *SeatUpdates) {
	watchInvalidations(ctx, hub, func(ctx context.Context) (grpc.ServerStreamingClient[inventoryv1.WatchSeatChangesResponse], error) {
		return inventory.WatchSeatChanges(ctx, &inventoryv1.WatchSeatChangesRequest{SessionId: hub.sessionID})
	})
}

func watchReservationChanges(ctx context.Context, reservation reservationv1.ReservationServiceClient, hub *SeatUpdates) {
	watchInvalidations(ctx, hub, func(ctx context.Context) (grpc.ServerStreamingClient[reservationv1.WatchWaitlistChangesResponse], error) {
		return reservation.WatchWaitlistChanges(ctx, &reservationv1.WatchWaitlistChangesRequest{SessionId: hub.sessionID})
	})
}

func watchInvalidations[T any](ctx context.Context, hub *SeatUpdates, open func(context.Context) (grpc.ServerStreamingClient[T], error)) {
	backoff := minWatchBackoff
	for ctx.Err() == nil {
		if forwardInvalidations(ctx, hub, open) {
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

// forwardInvalidations reports whether the stream ever became ready. The first
// message also invalidates browser snapshots after reconnect.
func forwardInvalidations[T any](ctx context.Context, hub *SeatUpdates, open func(context.Context) (grpc.ServerStreamingClient[T], error)) bool {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	stream, err := open(ctx)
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
