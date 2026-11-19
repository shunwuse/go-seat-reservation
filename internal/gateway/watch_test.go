package gateway

import (
	"context"
	"io"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"google.golang.org/grpc"
)

func TestInventoryStreamResyncsConnectedBrowsersAfterReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	hub := NewSeatUpdates("evening")
	updates, unsubscribe := hub.subscribe()
	defer unsubscribe()

	attempts := make(chan streamAttempt, 2)
	client := inventoryStreamStub{attempts: attempts}
	done := make(chan struct{})
	go func() {
		defer close(done)

		watchSeatChanges(ctx, client, hub)
	}()

	nextAttempt := func() streamAttempt {
		t.Helper()
		select {
		case attempt := <-attempts:
			if attempt.session != "evening" {
				t.Fatalf("subscribed to %q instead of evening", attempt.session)
			}

			return attempt
		case <-ctx.Done():
			t.Fatal("Inventory stream was not opened")

			return streamAttempt{}
		}
	}
	expectNotification := func() {
		t.Helper()
		select {
		case <-updates:
		case <-ctx.Done():
			t.Fatal("browser did not receive an invalidation")
		}
	}

	first := nextAttempt()
	first.replies <- nil
	expectNotification()
	first.replies <- io.EOF

	// Changes during the outage aren't replayed. Even the first response on
	// its own must cause the still-connected browser to load a fresh snapshot.
	second := nextAttempt()
	second.replies <- nil
	expectNotification()

	cancel()
	<-done
}

type streamAttempt struct {
	session string
	replies chan error
}

type inventoryStreamStub struct {
	inventoryv1.SeatInventoryServiceClient
	attempts chan<- streamAttempt
}

func (s inventoryStreamStub) WatchSeatChanges(ctx context.Context, req *inventoryv1.WatchSeatChangesRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[inventoryv1.WatchSeatChangesResponse], error) {
	attempt := streamAttempt{session: req.GetSessionId(), replies: make(chan error, 1)}
	select {
	case s.attempts <- attempt:
		return seatStreamStub{ctx: ctx, replies: attempt.replies}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type seatStreamStub struct {
	grpc.ClientStream
	ctx     context.Context
	replies <-chan error
}

func (s seatStreamStub) Recv() (*inventoryv1.WatchSeatChangesResponse, error) {
	select {
	case err := <-s.replies:
		if err != nil {
			return nil, err
		}

		return &inventoryv1.WatchSeatChangesResponse{}, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}
