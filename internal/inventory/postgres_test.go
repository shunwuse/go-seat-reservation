package inventory_test

import (
	"context"
	"crypto/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"example.com/seat-reservation/internal/inventory"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPostgresConcurrentHold(t *testing.T) {
	pool := newPostgresTestPool(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	service, err := inventory.NewPostgresServer(ctx, pool, "demo", []string{"A11", "A12"})
	if err != nil {
		t.Fatal(err)
	}
	client := newClientForServer(t, service)

	start := make(chan struct{})
	results := make(chan error, 2)
	for _, operationID := range []string{"hold-a", "hold-b"} {
		go func() {
			<-start
			_, err := client.HoldSeat(ctx, &inventoryv1.HoldSeatRequest{
				SessionId: "demo", SeatId: "A12", OperationId: operationID,
			})
			results <- err
		}()
	}
	close(start)

	var wins, conflicts int
	for range 2 {
		err := <-results
		switch status.Code(err) {
		case codes.OK:
			wins++
		case codes.FailedPrecondition:
			conflicts++
		default:
			t.Errorf("unexpected hold error: %v", err)
		}
	}
	if wins != 1 || conflicts != 1 {
		t.Fatalf("got %d wins and %d conflicts; want one of each", wins, conflicts)
	}

	seats, err := client.ListSeats(ctx, &inventoryv1.ListSeatsRequest{SessionId: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	assertSeatMap(t, seats, inventoryv1.SeatState_SEAT_STATE_HELD)
}

func newPostgresTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("INVENTORY_TEST_DSN")
	if dsn == "" {
		t.Skip("set INVENTORY_TEST_DSN to run PostgreSQL integration tests")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal("invalid INVENTORY_TEST_DSN")
	}
	const migrationsDir = "../../db/inventory"
	migrations, err := os.ReadDir(migrationsDir)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	admin, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)

	// Each test owns its schema and never touches another schema's inventory rows.
	schema := "inventory_test_" + strings.ToLower(rand.Text())
	identifier := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+identifier); err != nil {
		t.Fatalf("create test schema: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+identifier+" CASCADE"); err != nil {
			t.Errorf("drop test schema: %v", err)
		}
	})

	testCfg := admin.Config()
	testCfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, testCfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	for _, file := range migrations {
		if file.IsDir() || filepath.Ext(file.Name()) != ".sql" {
			continue
		}

		sql, err := os.ReadFile(filepath.Join(migrationsDir, file.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, string(sql)); err != nil {
			t.Fatalf("apply migration %s: %v", file.Name(), err)
		}
	}

	return pool
}
