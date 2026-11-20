package reservation_test

import (
	"context"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/inventory"
	"example.com/seat-reservation/internal/reservation"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRecoveryDiscardsMissingOrExpiredHolds(t *testing.T) {
	for _, scenario := range []string{"not executed", "expired after commit"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			cfg := newReservationTestDatabase(t)
			pool, err := pgxpool.NewWithConfig(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(pool.Close)

			// Set a clock that can return an already-expired outcome without a sleep.
			clock := time.Now().Add(-time.Minute)
			seats := inventory.NewServerWithClock("demo", []string{"A12"}, func() time.Time { return clock })
			inventoryClient := waitlistInventoryClient(t, &inventoryWithHoldHandler{
				SeatInventoryServiceServer: seats,
				hold: func(ctx context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
					if scenario == "expired after commit" {
						if _, err := seats.HoldSeat(ctx, req); err != nil {
							return nil, err
						}
					}

					return nil, status.Error(codes.Unavailable, "injected ambiguous result")
				},
			})
			bookings := reservation.NewPostgresServer(inventoryClient, pool)
			_, err = bookings.CreateReservation(ctx, &reservationv1.CreateReservationRequest{SessionId: "demo", SeatId: "A12", CustomerId: "alice"})
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("Hold returned %v; want Unavailable", err)
			}
			if err := bookings.RecoverPendingHolds(ctx); err != nil {
				t.Fatal(err)
			}

			var pending, recovered int
			if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM reservation_hold_intents), (SELECT count(*) FROM reservations)`).Scan(&pending, &recovered); err != nil {
				t.Fatal(err)
			}
			if pending != 0 || recovered != 0 {
				t.Fatalf("got %d pending intents, %d recovered reservations; want none", pending, recovered)
			}
		})
	}
}

func TestRecoveryDoesNotFenceAnInFlightHold(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	seats := inventory.NewServer("demo", []string{"A12"})
	entered := make(chan struct{}, 1)
	proceed := make(chan struct{})
	conn := newConn(t, func(server *grpc.Server) {
		inventoryv1.RegisterSeatInventoryServiceServer(server, &inventoryWithHoldHandler{
			SeatInventoryServiceServer: seats,
			hold: func(ctx context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
				select {
				case entered <- struct{}{}:
				default:
				}
				select {
				case <-proceed:
					return seats.HoldSeat(ctx, req)
				case <-ctx.Done():
					return nil, status.FromContextError(ctx.Err()).Err()
				}
			},
		})
	})
	bookings := reservation.NewServer(inventoryv1.NewSeatInventoryServiceClient(conn))
	result := make(chan error, 1)
	go func() {
		_, err := bookings.CreateReservation(ctx, &reservationv1.CreateReservationRequest{SessionId: "demo", SeatId: "A12", CustomerId: "alice"})
		result <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("foreground Hold did not start")
	}

	// Keep the foreground operation blocked while a recovery pass times out
	// waiting for the same seat. It must not mark that operation as missing.
	passCtx, stop := context.WithTimeout(ctx, 30*time.Millisecond)
	err := bookings.RecoverPendingHolds(passCtx)
	stop()
	close(proceed)
	if err == nil {
		t.Fatal("recovery unexpectedly completed while the foreground Hold was in flight")
	}
	if err := <-result; err != nil {
		t.Fatalf("foreground Hold lost to recovery: %v", err)
	}
	if err := bookings.RecoverPendingHolds(ctx); err != nil {
		t.Fatal(err)
	}
}
