package gateway_test

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/gateway"
	"example.com/seat-reservation/internal/inventory"
	"example.com/seat-reservation/internal/reservation"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAbortedPostgresHoldResolvesOnlyCommittedOutcome(t *testing.T) {
	inventoryDSN, bookingDSN := os.Getenv("INVENTORY_TEST_DSN"), os.Getenv("RESERVATION_TEST_DSN")
	if inventoryDSN == "" || bookingDSN == "" {
		t.Skip("set INVENTORY_TEST_DSN and RESERVATION_TEST_DSN to run PostgreSQL cancellation tests")
	}
	for _, phase := range []struct {
		name      string
		committed bool
	}{
		{name: "while_inventory_waits_for_lock"},
		{name: "after_inventory_commit_before_rpc_reply", committed: true},
	} {
		t.Run(phase.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			stock := newCancellationPostgresPool(t, ctx, "inventory", inventoryDSN)
			booking := newCancellationPostgresPool(t, ctx, "reservation", bookingDSN)
			store, err := inventory.NewPostgresServer(ctx, stock, "demo", []string{"A12"})
			if err != nil {
				t.Fatal(err)
			}
			seats := &postgresAbortHoldInventory{
				SeatInventoryServiceServer: store,
				withholdReply:              phase.committed,
				committed:                  make(chan holdAttempt, 1),
				finished:                   make(chan postgresHoldExit, 1),
			}
			inventoryConn := tracedConn(t, grpc.EmptyServerOption{}, grpc.EmptyDialOption{}, func(s *grpc.Server) {
				inventoryv1.RegisterSeatInventoryServiceServer(s, seats)
			})
			inventoryClient := inventoryv1.NewSeatInventoryServiceClient(inventoryConn)
			bookings := reservation.NewPostgresServer(inventoryClient, booking)
			reservationEnded := make(chan error, 2)
			reservationConn := tracedConn(t, grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
				response, err := handler(ctx, req)
				if info.FullMethod == reservationv1.ReservationService_CreateReservation_FullMethodName {
					reservationEnded <- ctx.Err()
				}

				return response, err
			}), grpc.EmptyDialOption{}, func(s *grpc.Server) {
				reservationv1.RegisterReservationServiceServer(s, bookings)
			})
			resolver := gateway.NewResolver(inventoryClient, reservationv1.NewReservationServiceClient(reservationConn), nil)
			server := httptest.NewServer(gateway.GraphQLHandler(resolver, slog.New(slog.NewTextHandler(io.Discard, nil)), nil))
			defer server.Close()

			var blocker pgx.Tx
			if !phase.committed {
				blocker, err = stock.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = blocker.Rollback(ctx) }()
				if _, err := blocker.Exec(ctx, `SELECT session_id FROM inventory_sessions WHERE session_id = 'demo' FOR UPDATE`); err != nil {
					t.Fatal(err)
				}
			}

			requestCtx, abort := context.WithCancel(ctx)
			defer abort()
			request := cancellationGraphRequest(t, requestCtx, server.URL, holdMutation)
			caller := make(chan error, 1)
			go func() {
				response, err := server.Client().Do(request)
				if response != nil {
					_ = response.Body.Close()
				}
				caller <- err
			}()
			var original holdAttempt
			if phase.committed {
				original = receiveCancellationSignal(t, ctx, "committed Inventory Hold", seats.committed)
			} else {
				assertCancellationDatabaseWait(t, ctx, stock, int32(blocker.Conn().PgConn().PID()))
			}
			abort()
			if err := receiveCancellationSignal(t, ctx, "HTTP caller", caller); !errors.Is(err, context.Canceled) {
				t.Fatalf("caller did not see cancellation: %v", err)
			}
			ended := receiveCancellationSignal(t, ctx, "Inventory Hold exit", seats.finished)
			if ended.operationID == "" || status.Code(ended.err) != codes.Canceled || !errors.Is(ended.contextErr, context.Canceled) {
				t.Fatalf("Inventory did not stop for explicit cancellation: %+v", ended)
			}
			if err := receiveCancellationSignal(t, ctx, "Reservation Hold exit", reservationEnded); !errors.Is(err, context.Canceled) {
				t.Fatalf("Reservation did not stop for explicit cancellation: %v", err)
			}
			if blocker != nil {
				if err := blocker.Rollback(ctx); err != nil {
					t.Fatal(err)
				}
			}

			var pendingID string
			if err := booking.QueryRow(ctx, `SELECT reservation_id FROM reservation_hold_intents`).Scan(&pendingID); err != nil || pendingID != ended.operationID {
				t.Fatalf("foreground did not leave its original intent: %q, %v", pendingID, err)
			}
			var holdID *string
			var expiry *time.Time
			err = stock.QueryRow(ctx, `SELECT hold_id, expires_at FROM inventory_seats WHERE session_id = 'demo' AND seat_id = 'A12'`).Scan(&holdID, &expiry)
			if err != nil {
				t.Fatal(err)
			}
			if phase.committed {
				if original.operationID != pendingID || holdID == nil || expiry == nil || *holdID != original.response.GetHoldId() || !expiry.Equal(original.response.GetExpiresAt().AsTime()) {
					t.Fatal("Inventory did not persist its original Hold before the response was canceled")
				}
			} else {
				var writes int
				if err := stock.QueryRow(ctx, `SELECT count(*) FROM inventory_hold_operations`).Scan(&writes); err != nil || writes != 0 || holdID != nil || expiry != nil {
					t.Fatalf("the canceled waiter wrote after the lock was released: %d operations, hold %v, expiry %v, err %v", writes, holdID, expiry, err)
				}
			}

			workerCtx, stopWorker := context.WithCancel(ctx)
			workerDone := make(chan struct{})
			go func() {
				defer close(workerDone)
				bookings.RunHoldRecovery(workerCtx)
			}()
			defer func() {
				stopWorker()
				<-workerDone
			}()
			waitCancellationDatabase(t, ctx, "background worker clearing the pending intent", func() (bool, error) {
				var remains bool
				err := booking.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM reservation_hold_intents)`).Scan(&remains)

				return !remains, err
			})

			const snapshot = `query { session(id:"demo", customerId:"alice") { seats { state } reservations { id state expiresAt } } }`
			var view struct {
				Session struct {
					Seats        []struct{ State string }
					Reservations []struct{ ID, State, ExpiresAt string }
				}
			}
			readCancellationGraphResponse(t, server, cancellationGraphRequest(t, ctx, server.URL, snapshot), &view)
			if seats.calls.Load() != 1 || len(view.Session.Seats) != 1 {
				t.Fatalf("unexpected calls or seat map after recovery: %d Hold calls, %+v", seats.calls.Load(), view)
			}
			recovered := view.Session.Reservations
			if phase.committed {
				var storedID string
				var storedExpiry time.Time
				err := booking.QueryRow(ctx, `SELECT hold_id, expires_at FROM reservations WHERE reservation_id = $1`, pendingID).Scan(&storedID, &storedExpiry)
				if err != nil || storedID != *holdID || !storedExpiry.Equal(*expiry) {
					t.Fatalf("recovery did not preserve the original Hold ID and expiry: %q, %v, %v", storedID, storedExpiry, err)
				}
				if view.Session.Seats[0].State != "HELD" || len(recovered) != 1 || recovered[0].ID != pendingID || recovered[0].State != "HELD" || recovered[0].ExpiresAt != expiry.UTC().Format(time.RFC3339Nano) {
					t.Fatalf("snapshot does not expose exactly one recovered Hold: %+v", view)
				}

				return
			}
			if view.Session.Seats[0].State != "AVAILABLE" || len(recovered) != 0 {
				t.Fatalf("recovery created an uncommitted Hold: %+v", view)
			}
			var next struct{ HoldSeat struct{ ID, State string } }
			readCancellationGraphResponse(t, server, cancellationGraphRequest(t, ctx, server.URL, holdMutation), &next)
			if next.HoldSeat.State != "HELD" || next.HoldSeat.ID == "" || next.HoldSeat.ID == pendingID {
				t.Fatalf("a new Hold should succeed with a new operation ID: %+v", next)
			}
		})
	}
}

type postgresHoldExit struct {
	operationID string
	err         error
	contextErr  error
}

type postgresAbortHoldInventory struct {
	inventoryv1.SeatInventoryServiceServer
	withholdReply bool
	calls         atomic.Int32
	committed     chan holdAttempt
	finished      chan postgresHoldExit
}

func (s *postgresAbortHoldInventory) HoldSeat(ctx context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
	first := s.calls.Add(1) == 1
	response, err := s.SeatInventoryServiceServer.HoldSeat(ctx, req)
	if !first {
		return response, err
	}
	if s.withholdReply && err == nil {
		s.committed <- holdAttempt{operationID: req.GetOperationId(), response: response}
		<-ctx.Done()
		err = status.FromContextError(ctx.Err()).Err()
	}
	s.finished <- postgresHoldExit{operationID: req.GetOperationId(), err: err, contextErr: ctx.Err()}
	if err != nil {
		return nil, err
	}

	return response, nil
}

func assertCancellationDatabaseWait(t *testing.T, ctx context.Context, stock *pgxpool.Pool, blockerPID int32) {
	t.Helper()

	app := stock.Config().ConnConfig.RuntimeParams["application_name"]
	waitCancellationDatabase(t, ctx, "the Inventory transaction waiting on the session row", func() (bool, error) {
		var waiting bool
		err := stock.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM pg_stat_activity
			WHERE application_name = $1 AND $2 = ANY(pg_blocking_pids(pid))
		)`, app, blockerPID).Scan(&waiting)

		return waiting, err
	})
}

func waitCancellationDatabase(t *testing.T, ctx context.Context, reason string, condition func() (bool, error)) {
	t.Helper()

	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	for {
		ready, err := condition()
		if err != nil {
			t.Fatalf("checking %s: %v", reason, err)
		}
		if ready {
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", reason, ctx.Err())
		}
	}
}

func newCancellationPostgresPool(t *testing.T, ctx context.Context, service, dsn string) *pgxpool.Pool {
	t.Helper()

	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("invalid %s test DSN", service)
	}
	admin, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	schema := "cancel_" + service + "_" + strings.ToLower(rand.Text())
	identifier := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+identifier); err != nil {
		t.Fatalf("create isolated %s schema: %v", service, err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(cleanup, "DROP SCHEMA "+identifier+" CASCADE"); err != nil {
			t.Errorf("drop test schema: %v", err)
		}
	})
	config = admin.Config()
	config.ConnConfig.RuntimeParams["search_path"] = schema
	config.ConnConfig.RuntimeParams["application_name"] = schema
	config.MaxConns = max(config.MaxConns, 3) // Blocker, blocked writer, and lock observer.
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	migrations, err := filepath.Glob(filepath.Join("..", "..", "db", service, "*.sql"))
	if err != nil || len(migrations) == 0 {
		t.Fatalf("find %s migrations: %v", service, err)
	}
	for _, name := range migrations {
		sql, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, string(sql)); err != nil {
			t.Fatalf("apply %s: %v", name, err)
		}
	}

	return pool
}
