package reservation_test

import (
	"context"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/inventory"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCreateReservationPersistsHoldIntent(t *testing.T) {
	for _, tt := range []struct {
		name            string
		outcome         codes.Code
		wantAttempts    int
		wantIntent      bool
		wantReservation bool
		wantSeat        inventoryv1.SeatState
	}{
		{"success completes the intent", codes.OK, 1, false, true, inventoryv1.SeatState_SEAT_STATE_HELD},
		{"definitive rejection discards the intent", codes.FailedPrecondition, 1, false, false, inventoryv1.SeatState_SEAT_STATE_AVAILABLE},
		{"lost responses retain the intent", codes.Unavailable, 2, true, false, inventoryv1.SeatState_SEAT_STATE_HELD},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := newReservationTestDatabase(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			pool, err := pgxpool.NewWithConfig(ctx, cfg.Copy())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(pool.Close)

			seats := inventory.NewServer("demo", []string{"A12"})
			attempts := make(chan string, 2)
			inventoryConn := newConn(t, func(server *grpc.Server) {
				inventoryv1.RegisterSeatInventoryServiceServer(server, &inventoryWithHoldHandler{
					SeatInventoryServiceServer: seats,
					hold: func(ctx context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
						id := req.GetOperationId()
						var customer, session, seat string
						err := pool.QueryRow(ctx, `
							SELECT customer_id, session_id, seat_id
							FROM reservation_hold_intents WHERE reservation_id = $1
						`, id).Scan(&customer, &session, &seat)
						if err != nil {
							return nil, status.Errorf(codes.Internal, "inventory could not read the committed intent: %v", err)
						}
						if id == "" || customer != "alice" || session != req.GetSessionId() || seat != req.GetSeatId() {
							return nil, status.Error(codes.Internal, "stored intent does not match the hold request")
						}
						select {
						case attempts <- id:
						default:
							return nil, status.Error(codes.Internal, "unexpected extra hold attempt")
						}

						if tt.outcome == codes.FailedPrecondition {
							return nil, status.Error(codes.FailedPrecondition, "injected rejection")
						}
						held, err := seats.HoldSeat(ctx, req)
						if err != nil {
							return nil, err
						}
						if tt.outcome == codes.Unavailable {
							return nil, status.Error(codes.Unavailable, "injected lost response after holding the seat")
						}
						return held, nil
					},
				})
			})
			inventoryClient := inventoryv1.NewSeatInventoryServiceClient(inventoryConn)
			client := newPostgresReservationClient(t, ctx, cfg.Copy(), inventoryClient)

			created, err := client.CreateReservation(ctx, &reservationv1.CreateReservationRequest{
				SessionId: "demo", SeatId: "A12", CustomerId: "alice",
			})
			if got := status.Code(err); got != tt.outcome {
				t.Fatalf("create returned %v; want status %s", err, tt.outcome)
			}
			if got := len(attempts); got != tt.wantAttempts {
				t.Fatalf("got %d hold attempts with a committed intent; want %d", got, tt.wantAttempts)
			}
			id := <-attempts
			if tt.wantAttempts == 2 {
				if retryID := <-attempts; retryID != id {
					t.Fatalf("retry used operation %q; want %q", retryID, id)
				}
			}
			if tt.wantReservation && created.GetReservation().GetReservationId() != id {
				t.Fatalf("created reservation %v; want ID %q", created, id)
			}

			var hasIntent, hasReservation bool
			if err := pool.QueryRow(ctx, `
				SELECT EXISTS (SELECT 1 FROM reservation_hold_intents WHERE reservation_id = $1),
				       EXISTS (SELECT 1 FROM reservations WHERE reservation_id = $1)
			`, id).Scan(&hasIntent, &hasReservation); err != nil {
				t.Fatal(err)
			}
			if hasIntent != tt.wantIntent || hasReservation != tt.wantReservation {
				t.Fatalf("intent exists: %t; reservation exists: %t; want %t and %t",
					hasIntent, hasReservation, tt.wantIntent, tt.wantReservation)
			}
			assertSeatState(t, ctx, inventoryClient, tt.wantSeat)
		})
	}
}
