package inventory_test

import (
	"context"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"example.com/seat-reservation/internal/inventory"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
)

func TestPostgresReplaysHoldAfterRestart(t *testing.T) {
	database := newPostgresTestPool(t)
	req := &inventoryv1.HoldSeatRequest{SessionId: "demo", SeatId: "A12", OperationId: "hold-1"}
	var original *inventoryv1.HoldSeatResponse

	// Both the gRPC server and its connection pool close when this subtest ends.
	if !t.Run("hold before restart", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		client := newPostgresTestClient(t, ctx, database.Config())

		hold, err := client.HoldSeat(ctx, req)
		if err != nil {
			t.Fatalf("hold before restart: %v", err)
		}
		if hold.GetHoldId() == "" || !hold.GetExpiresAt().IsValid() {
			t.Fatalf("expected a hold ID and expiry, got %v", hold)
		}
		original = hold
	}) {
		return
	}

	t.Run("replay after restart", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		client := newPostgresTestClient(t, ctx, database.Config())

		// Inspect the state before retrying: replay must not recreate a lost hold.
		seats, err := client.ListSeats(ctx, &inventoryv1.ListSeatsRequest{SessionId: "demo"})
		if err != nil {
			t.Fatalf("list seats after restart: %v", err)
		}
		assertSeatMap(t, seats, inventoryv1.SeatState_SEAT_STATE_HELD)

		replay, err := client.HoldSeat(ctx, req)
		if err != nil {
			t.Fatalf("replay hold after restart: %v", err)
		}
		if !proto.Equal(original, replay) {
			t.Fatalf("replay returned %v; want the original hold %v", replay, original)
		}
	})
}

func newPostgresTestClient(t *testing.T, ctx context.Context, cfg *pgxpool.Config) inventoryv1.SeatInventoryServiceClient {
	t.Helper()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	service, err := inventory.NewPostgresServer(ctx, pool, "demo", []string{"A11", "A12"})
	if err != nil {
		t.Fatal(err)
	}
	return newClientForServer(t, service)
}
