package main

import (
	"context"
	"fmt"
	"net"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"example.com/seat-reservation/internal/inventory"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type inventoryFixture struct {
	address string
	server  *grpc.Server
	cancel  context.CancelFunc
}

func (f *inventoryFixture) start(ctx context.Context, addr string) (time.Time, error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return time.Time{}, err
	}

	var ids []string
	for row := 'A'; row <= 'F'; row++ {
		for number := 11; number <= 18; number++ {
			ids = append(ids, fmt.Sprintf("%c%d", row, number))
		}
	}

	ctx, cancel := context.WithCancel(ctx)
	f.address = listener.Addr().String()
	f.server = grpc.NewServer()
	f.cancel = cancel
	service := inventory.NewSessionServer(inventory.NewServer(sampleSession, ids), inventory.NewServer("evening", ids))
	service.StartExpiryNotifications(ctx)
	inventoryv1.RegisterSeatInventoryServiceServer(f.server, service)
	ready := time.Now()
	go f.server.Serve(listener)

	return ready, nil
}

func (f *inventoryFixture) stop() {
	f.cancel()
	f.server.Stop()
}

// Same 1 s cadence, 750 ms deadline and reconnect invalidation as the polling
// version removed by f50fed0. Kept outside production wiring.
func poll(ctx context.Context, client inventoryv1.SeatInventoryServiceClient, session string, notify func(string)) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	var previous *inventoryv1.ListSeatsResponse
	stale := false
	for {
		callCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
		snapshot, err := client.ListSeats(callCtx, &inventoryv1.ListSeatsRequest{SessionId: session})
		cancel()
		if err == nil {
			if stale || !proto.Equal(previous, snapshot) {
				notify(session)
			}
			previous = snapshot
		}
		stale = err != nil

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
