package reservation_test

import (
	"context"
	"sync/atomic"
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
	"google.golang.org/protobuf/proto"
)

func TestRecoverPendingHoldAfterReservationRestart(t *testing.T) {
	cfg := newReservationTestDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := pgxpool.NewWithConfig(ctx, cfg.Copy())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	seats := inventory.NewServerWithClock("demo", []string{"A12"}, func() time.Time {
		return time.Now().Truncate(time.Microsecond)
	})
	var inventoryAvailable atomic.Bool
	firstRecovery := make(chan string, 1)
	type completedHold struct {
		operationID string
		response    *inventoryv1.HoldSeatResponse
	}
	completed := make(chan completedHold, 1)
	inventoryConn := newConn(t, func(server *grpc.Server) {
		inventoryv1.RegisterSeatInventoryServiceServer(server, &inventoryWithRecoveryFault{
			SeatInventoryServiceServer: &inventoryWithHoldHandler{
				SeatInventoryServiceServer: seats,
				hold: func(ctx context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
					response, err := seats.HoldSeat(ctx, req)
					if err != nil {
						return nil, err
					}
					select {
					case completed <- completedHold{operationID: req.GetOperationId(), response: response}:
					default:
					}

					return nil, status.Error(codes.Unavailable, "injected lost hold response")
				},
			},
			resolve: func(ctx context.Context, req *inventoryv1.ResolveHoldOutcomeRequest) (*inventoryv1.ResolveHoldOutcomeResponse, error) {
				if !inventoryAvailable.Load() {
					select {
					case firstRecovery <- req.GetOperationId():
					default:
					}

					return nil, status.Error(codes.Unavailable, "injected startup outage")
				}

				return seats.ResolveHoldOutcome(ctx, req)
			},
		})
	})
	inventoryClient := inventoryv1.NewSeatInventoryServiceClient(inventoryConn)
	if !t.Run("hold succeeds but the result is lost", func(t *testing.T) {
		client := newPostgresReservationClient(t, ctx, cfg.Copy(), inventoryClient)
		_, err := client.CreateReservation(ctx, &reservationv1.CreateReservationRequest{
			SessionId: "demo", SeatId: "A12", CustomerId: "alice",
		})
		if got := status.Code(err); got != codes.Unavailable {
			t.Fatalf("create returned %v; want Unavailable", err)
		}
		assertSeatState(t, ctx, inventoryClient, inventoryv1.SeatState_SEAT_STATE_HELD)
	}) {
		return
	}

	var original completedHold
	select {
	case original = <-completed:
	default:
		t.Fatal("Inventory did not hold a seat before losing its response")
	}
	var pendingID string
	if err := pool.QueryRow(ctx, `SELECT reservation_id FROM reservation_hold_intents`).Scan(&pendingID); err != nil {
		t.Fatalf("read pending intent before restart: %v", err)
	}
	if pendingID == "" || pendingID != original.operationID {
		t.Fatalf("pending intent ID = %q; want operation ID %q", pendingID, original.operationID)
	}

	t.Run("retry after startup outage recovers the original hold", func(t *testing.T) {
		newPool, err := pgxpool.NewWithConfig(ctx, cfg.Copy())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(newPool.Close)
		service := reservation.NewPostgresServer(inventoryClient, newPool)
		conn := newConn(t, func(server *grpc.Server) {
			reservationv1.RegisterReservationServiceServer(server, service)
		})
		client := reservationv1.NewReservationServiceClient(conn)
		watch, err := client.WatchWaitlistChanges(ctx, &reservationv1.WatchWaitlistChangesRequest{SessionId: "demo"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := watch.Recv(); err != nil {
			t.Fatalf("receive initial invalidation: %v", err)
		}

		workerCtx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)

			service.RunHoldRecovery(workerCtx)
		}()
		t.Cleanup(func() {
			stop()
			<-done
		})
		select {
		case operationID := <-firstRecovery:
			if operationID != pendingID {
				t.Fatalf("first recovery used operation ID %q; want %q", operationID, pendingID)
			}
		case <-ctx.Done():
			t.Fatal("startup recovery did not attempt to resolve the intent")
		}

		request := &reservationv1.GetReservationRequest{ReservationId: pendingID, CustomerId: "alice"}
		if _, err := client.GetReservation(ctx, request); status.Code(err) != codes.NotFound {
			t.Fatalf("Reservation should serve reads during the outage, but hide the intent: %v", err)
		}
		inventoryAvailable.Store(true)
		if _, err := watch.Recv(); err != nil {
			t.Fatalf("no invalidation after background recovery: %v", err)
		}
		response, err := client.GetReservation(ctx, request)
		if err != nil {
			t.Fatalf("get recovered reservation: %v", err)
		}
		recovered := response.GetReservation()
		if recovered.GetState() != reservationv1.ReservationState_RESERVATION_STATE_HELD ||
			!proto.Equal(recovered.GetExpiresAt(), original.response.GetExpiresAt()) {
			t.Fatalf("recovered reservation = %v; want HELD with the original expiry", recovered)
		}

		var holdID string
		var pending bool
		if err := pool.QueryRow(ctx, `
			SELECT hold_id, EXISTS (SELECT 1 FROM reservation_hold_intents WHERE reservation_id = $1)
			FROM reservations WHERE reservation_id = $1
		`, pendingID).Scan(&holdID, &pending); err != nil {
			t.Fatalf("read recovered reservation: %v", err)
		}
		if holdID != original.response.GetHoldId() || pending {
			t.Fatalf("hold ID = %q, pending = %t; want original hold %q and no pending intent", holdID, pending, original.response.GetHoldId())
		}
		list, err := client.ListReservations(ctx, &reservationv1.ListReservationsRequest{SessionId: "demo", CustomerId: "alice"})
		if err != nil || len(list.GetReservations()) != 1 {
			t.Fatalf("recovery should produce exactly one reservation: %v, %v", list, err)
		}
	})
}

type inventoryWithRecoveryFault struct {
	inventoryv1.SeatInventoryServiceServer
	resolve func(context.Context, *inventoryv1.ResolveHoldOutcomeRequest) (*inventoryv1.ResolveHoldOutcomeResponse, error)
}

func (s *inventoryWithRecoveryFault) ResolveHoldOutcome(ctx context.Context, req *inventoryv1.ResolveHoldOutcomeRequest) (*inventoryv1.ResolveHoldOutcomeResponse, error) {
	return s.resolve(ctx, req)
}
