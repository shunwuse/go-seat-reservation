package inventory_test

import (
	"context"
	"crypto/rand"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"example.com/seat-reservation/internal/inventory"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPostgresReplicaInvalidations(t *testing.T) {
	pool := newPostgresTestPool(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()

	a := newWatchReplica(t, ctx, pool)
	b := newWatchReplica(t, ctx, pool)
	writer, reader := newClientForServer(t, a), newClientForServer(t, b)
	demo := seatEvents(t, ctx, reader, "demo")
	evening := seatEvents(t, ctx, reader, "evening")
	waitSeatEvent(t, ctx, demo)
	waitSeatEvent(t, ctx, evening)
	startWatchListener(t, ctx, b, pool.Config().ConnConfig)
	waitSeatEvent(t, ctx, demo) // The listener announces readiness after LISTEN commits.
	waitSeatEvent(t, ctx, evening)

	hold := &inventoryv1.HoldSeatRequest{SessionId: "demo", SeatId: "A11", OperationId: "committed"}
	held, err := writer.HoldSeat(ctx, hold)
	if err != nil {
		t.Fatal(err)
	}
	waitSeatEvent(t, ctx, demo)
	assertRemoteSeat(t, ctx, reader, "A11", inventoryv1.SeatState_SEAT_STATE_HELD)
	if _, err := writer.HoldSeat(ctx, hold); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.HoldSeat(ctx, &inventoryv1.HoldSeatRequest{SessionId: "demo", SeatId: "A11", OperationId: "conflict"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected a conflict, got %v", err)
	}

	// Fail after saveHold but before the operation can be persisted.
	if _, err := pool.Exec(ctx, `ALTER TABLE inventory_hold_operations ADD CHECK (operation_id <> 'roll-back')`); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.HoldSeat(ctx, &inventoryv1.HoldSeatRequest{SessionId: "demo", SeatId: "A12", OperationId: "roll-back"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("expected a storage error, got %v", err)
	}
	assertRemoteSeat(t, ctx, reader, "A12", inventoryv1.SeatState_SEAT_STATE_AVAILABLE)
	assertNoSeatEvents(t, demo, evening)

	if _, err := writer.ConfirmSeat(ctx, &inventoryv1.ConfirmSeatRequest{SessionId: "demo", SeatId: "A11", HoldId: held.GetHoldId()}); err != nil {
		t.Fatal(err)
	}
	waitSeatEvent(t, ctx, demo)
	assertRemoteSeat(t, ctx, reader, "A11", inventoryv1.SeatState_SEAT_STATE_BOOKED)

	offer := &inventoryv1.OfferWaitlistHoldRequest{SessionId: "demo", SeatId: "A12", OperationId: "offer"}
	if _, err := writer.OfferWaitlistHold(ctx, offer); err != nil {
		t.Fatal(err)
	}
	waitSeatEvent(t, ctx, demo)
	assertRemoteSeat(t, ctx, reader, "A12", inventoryv1.SeatState_SEAT_STATE_HELD)
	if _, err := writer.WithdrawWaitlistOffer(ctx, &inventoryv1.WithdrawWaitlistOfferRequest{SessionId: "demo", SeatId: "A12", OperationId: "offer"}); err != nil {
		t.Fatal(err)
	}
	waitSeatEvent(t, ctx, demo)
	assertRemoteSeat(t, ctx, reader, "A12", inventoryv1.SeatState_SEAT_STATE_AVAILABLE)
	assertNoSeatEvents(t, demo, evening)
}

func TestPostgresReplicaListenerResyncsAfterDisconnect(t *testing.T) {
	pool := newPostgresTestPool(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()

	config := pool.Config()
	config.MinConns = 0
	config.MaxConns = 1
	readPool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(readPool.Close)
	a := newWatchReplica(t, ctx, pool)
	b := newWatchReplica(t, ctx, readPool)
	writer, reader := newClientForServer(t, a), newClientForServer(t, b)
	events := seatEvents(t, ctx, reader, "demo")
	waitSeatEvent(t, ctx, events)

	listener := config.ConnConfig.Copy()
	name := "inventory_test_listener_" + rand.Text()
	listener.RuntimeParams["application_name"] = name
	dial := listener.DialFunc
	var attempts atomic.Int32
	var once sync.Once
	reconnecting, resume := make(chan struct{}), make(chan struct{})
	listener.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if attempts.Add(1) > 1 {
			once.Do(func() { close(reconnecting) })
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-resume:
			}
		}

		return dial(ctx, network, addr)
	}
	startWatchListener(t, ctx, b, listener)
	waitSeatEvent(t, ctx, events)
	assertRemoteSeat(t, ctx, reader, "A11", inventoryv1.SeatState_SEAT_STATE_AVAILABLE)

	var killed bool
	if err := pool.QueryRow(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1`, name).Scan(&killed); err != nil || !killed {
		t.Fatalf("terminate the test's listener: killed=%v, err=%v", killed, err)
	}
	select {
	case <-reconnecting:
	case <-ctx.Done():
		t.Fatal("the listener did not try to reconnect")
	}

	held, err := writer.HoldSeat(ctx, &inventoryv1.HoldSeatRequest{SessionId: "demo", SeatId: "A11", OperationId: "missed"})
	if err != nil {
		t.Fatal(err)
	}
	assertNoSeatEvents(t, events, nil)
	close(resume)
	waitSeatEvent(t, ctx, events) // Catch-up on the original gRPC stream, not a replay.
	assertRemoteSeat(t, ctx, reader, "A11", inventoryv1.SeatState_SEAT_STATE_HELD)

	if _, err := writer.ReleaseHold(ctx, &inventoryv1.ReleaseHoldRequest{SessionId: "demo", SeatId: "A11", HoldId: held.GetHoldId()}); err != nil {
		t.Fatal(err)
	}
	waitSeatEvent(t, ctx, events)
	assertRemoteSeat(t, ctx, reader, "A11", inventoryv1.SeatState_SEAT_STATE_AVAILABLE)
}

func newWatchReplica(t *testing.T, ctx context.Context, pool *pgxpool.Pool) *inventory.SessionServer {
	t.Helper()

	var sessions []*inventory.Server
	for _, id := range []string{"demo", "evening"} {
		server, err := inventory.NewPostgresServer(ctx, pool, id, []string{"A11", "A12"})
		if err != nil {
			t.Fatal(err)
		}
		sessions = append(sessions, server)
	}

	return inventory.NewSessionServer(sessions...)
}

func startWatchListener(t *testing.T, ctx context.Context, server *inventory.SessionServer, config *pgx.ConnConfig) {
	t.Helper()

	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		server.RunPostgresInvalidations(ctx, config)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func seatEvents(t *testing.T, ctx context.Context, client inventoryv1.SeatInventoryServiceClient, sessionID string) <-chan error {
	t.Helper()

	stream, err := client.WatchSeatChanges(ctx, &inventoryv1.WatchSeatChangesRequest{SessionId: sessionID})
	if err != nil {
		t.Fatal(err)
	}
	events := make(chan error, 1)
	go func() {
		for {
			_, err := stream.Recv()
			select {
			case events <- err:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	return events
}

func waitSeatEvent(t *testing.T, ctx context.Context, events <-chan error) {
	t.Helper()

	select {
	case err := <-events:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("no seat invalidation")
	}
}

func assertNoSeatEvents(t *testing.T, first, second <-chan error) {
	t.Helper()

	select {
	case err := <-first:
		t.Fatalf("unexpected invalidation on the target session: %v", err)
	case err := <-second:
		t.Fatalf("unexpected invalidation on another session: %v", err)
	case <-time.After(80 * time.Millisecond):
	}
}

func assertRemoteSeat(t *testing.T, ctx context.Context, client inventoryv1.SeatInventoryServiceClient, id string, want inventoryv1.SeatState) {
	t.Helper()

	mapResponse, err := client.ListSeats(ctx, &inventoryv1.ListSeatsRequest{SessionId: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	for _, seat := range mapResponse.GetSeats() {
		if seat.GetSeatId() == id && seat.GetState() == want {
			return
		}
	}

	t.Fatalf("expected %s to be %s, got %v", id, want, mapResponse.GetSeats())
}
