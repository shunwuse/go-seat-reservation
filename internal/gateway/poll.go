package gateway

import (
	"context"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"google.golang.org/protobuf/proto"
)

// PollSeatUpdates uses unary reads; clients only receive an invalidation, not seat data.
func PollSeatUpdates(ctx context.Context, inventory inventoryv1.SeatInventoryServiceClient, hub *SeatUpdates) {
	poller := seatPoller{inventory: inventory, hub: hub}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	poller.pollOnce(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			poller.pollOnce(ctx)
		}
	}
}

type seatPoller struct {
	inventory inventoryv1.SeatInventoryServiceClient
	hub       *SeatUpdates
	previous  *inventoryv1.ListSeatsResponse
	stale     bool
}

func (p *seatPoller) pollOnce(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()

	snapshot, err := p.inventory.ListSeats(ctx, &inventoryv1.ListSeatsRequest{SessionId: p.hub.sessionID})
	if err != nil {
		p.stale = true
		return
	}
	if p.stale || !proto.Equal(p.previous, snapshot) {
		p.hub.Notify()
	}

	p.previous = snapshot
	p.stale = false
}
