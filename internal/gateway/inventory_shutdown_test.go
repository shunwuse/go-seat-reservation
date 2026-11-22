//go:build unix

package gateway_test

import (
	"context"
	"os"
	"syscall"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestInventorySIGTERMDrainsWritesWithWatchOpen(t *testing.T) {
	dsn := os.Getenv("INVENTORY_TEST_DSN")
	if dsn == "" {
		t.Skip("set INVENTORY_TEST_DSN to run Inventory's process shutdown test")
	}
	binary := buildShutdownBinary(t, "inventory")
	for _, tc := range []struct {
		name string
		want inventoryv1.SeatState
	}{
		{"hold", inventoryv1.SeatState_SEAT_STATE_HELD},
		{"release", inventoryv1.SeatState_SEAT_STATE_AVAILABLE},
		{"confirm", inventoryv1.SeatState_SEAT_STATE_BOOKED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			pool := newCancellationPostgresPool(t, ctx, "inventory", dsn)
			privateDSN := shutdownSchemaDSN(t, dsn, pool.Config().ConnConfig.RuntimeParams["search_path"])
			start := func() *shutdownProcess {
				return startShutdownProcess(t, ctx, binary, "inventory gRPC server listening on ", []string{"INVENTORY_DSN=" + privateDSN})
			}
			victim, survivor := start(), start()
			victimClient := shutdownInventoryClient(t, victim.address)
			survivorClient := shutdownInventoryClient(t, survivor.address)
			watch, err := victimClient.WatchSeatChanges(ctx, &inventoryv1.WatchSeatChangesRequest{SessionId: "demo"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := watch.Recv(); err != nil {
				t.Fatalf("watch not open before SIGTERM: %v", err)
			}
			watchEnded := make(chan error, 1)
			go func() {
				for {
					if _, err := watch.Recv(); err != nil {
						watchEnded <- err
						return
					}
				}
			}()

			req := &inventoryv1.HoldSeatRequest{SessionId: "demo", SeatId: "A12", OperationId: "drain-test"}
			var existing string
			if tc.name != "hold" {
				seed, err := survivorClient.HoldSeat(ctx, req)
				if err != nil || seed.GetHoldId() == "" {
					t.Fatalf("create setup Hold: %v, %v", seed, err)
				}
				existing = seed.GetHoldId()
			}
			lock, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = lock.Rollback(ctx) }()
			if _, err := lock.Exec(ctx, `SELECT session_id FROM inventory_sessions WHERE session_id = 'demo' FOR UPDATE`); err != nil {
				t.Fatal(err)
			}
			type rpcResult struct {
				hold *inventoryv1.HoldSeatResponse
				err  error
			}
			result := make(chan rpcResult, 1)
			go func() {
				var outcome rpcResult
				switch tc.name {
				case "hold":
					outcome.hold, outcome.err = victimClient.HoldSeat(ctx, req)
				case "release":
					_, outcome.err = victimClient.ReleaseHold(ctx, &inventoryv1.ReleaseHoldRequest{SessionId: "demo", SeatId: "A12", HoldId: existing})
				case "confirm":
					_, outcome.err = victimClient.ConfirmSeat(ctx, &inventoryv1.ConfirmSeatRequest{SessionId: "demo", SeatId: "A12", HoldId: existing})
				}
				result <- outcome
			}()
			pid := int32(lock.Conn().PgConn().PID())
			waitCancellationDatabase(t, ctx, "the in-flight Inventory write blocked on the session lock", func() (bool, error) {
				var waiting bool
				err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
					WHERE $1 = ANY(pg_blocking_pids(pid)) AND query LIKE '%FOR UPDATE')`, pid).Scan(&waiting)

				return waiting, err
			})
			if err := victim.cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			waitShutdownListener(t, ctx, victim.address)
			if err := lock.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			response := receiveCancellationSignal(t, ctx, "original Inventory RPC", result)
			if response.err != nil {
				t.Fatalf("original Inventory %s did not drain: %v", tc.name, response.err)
			}
			if err := receiveCancellationSignal(t, ctx, "Inventory watch ending", watchEnded); status.Code(err) != codes.Canceled {
				t.Fatalf("Inventory watch was not canceled during drain: %v", err)
			}
			select {
			case <-victim.done:
				if victim.err != nil {
					t.Fatalf("Inventory exit after drain: %v", victim.err)
				}
			case <-ctx.Done():
				t.Fatal("Inventory process did not exit")
			}
			view, err := survivorClient.ListSeats(ctx, &inventoryv1.ListSeatsRequest{SessionId: "demo"})
			if err != nil {
				t.Fatal(err)
			}
			var got inventoryv1.SeatState
			for _, seat := range view.GetSeats() {
				if seat.GetSeatId() == "A12" {
					got = seat.GetState()
				}
			}
			if got != tc.want {
				t.Fatalf("survivor did not see the drained write: got %v, want %v", got, tc.want)
			}
			if tc.name == "hold" {
				original, err := survivorClient.ResolveHoldOutcome(ctx, &inventoryv1.ResolveHoldOutcomeRequest{SessionId: "demo", SeatId: "A12", OperationId: req.GetOperationId()})
				if err != nil || response.hold.GetHoldId() == "" || !proto.Equal(response.hold, original.GetHold()) {
					t.Fatalf("survivor could not read the original Hold: %v, %v, %v", response.hold, original, err)
				}
			}
		})
	}
}

func shutdownInventoryClient(t *testing.T, address string) inventoryv1.SeatInventoryServiceClient {
	t.Helper()

	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return inventoryv1.NewSeatInventoryServiceClient(conn)
}
