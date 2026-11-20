package reservation_test

import (
	"context"
	"crypto/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/inventory"
	"example.com/seat-reservation/internal/reservation"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

func TestPostgresReservationSurvivesRestart(t *testing.T) {
	cfg := newReservationTestDatabase(t)
	inventoryConn := newConn(t, func(server *grpc.Server) {
		inventoryv1.RegisterSeatInventoryServiceServer(server, inventory.NewServer("demo", []string{"A12"}))
	})
	seats := inventoryv1.NewSeatInventoryServiceClient(inventoryConn)

	// Inventory stays up; each subtest starts and stops its own Reservation server and pool.
	var id string
	if !t.Run("create hold", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		client := newPostgresReservationClient(t, ctx, cfg.Copy(), seats)

		created, err := client.CreateReservation(ctx, &reservationv1.CreateReservationRequest{
			SessionId: "demo", SeatId: "A12", CustomerId: "alice",
		})
		if err != nil {
			t.Fatalf("create reservation: %v", err)
		}
		id = created.GetReservation().GetReservationId()
		if id == "" {
			t.Fatal("create returned no reservation ID")
		}
	}) {
		return
	}

	get := &reservationv1.GetReservationRequest{ReservationId: id, CustomerId: "alice"}
	var confirmed *reservationv1.Reservation
	if !t.Run("reload and confirm hold", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		client := newPostgresReservationClient(t, ctx, cfg.Copy(), seats)

		stored, err := client.GetReservation(ctx, get)
		if err != nil {
			t.Fatalf("read after restart: %v", err)
		}
		held := stored.GetReservation()
		if held.GetReservationId() != id || held.GetCustomerId() != "alice" || held.GetSessionId() != "demo" ||
			held.GetSeatId() != "A12" || !held.GetExpiresAt().IsValid() ||
			held.GetState() != reservationv1.ReservationState_RESERVATION_STATE_HELD {
			t.Fatalf("unexpected reservation after restart: %v", held)
		}

		res, err := client.ConfirmReservation(ctx, &reservationv1.ConfirmReservationRequest{
			ReservationId: id, CustomerId: "alice",
		})
		if err != nil {
			t.Fatalf("confirm using the stored hold: %v", err)
		}
		confirmed = res.GetReservation()
		if confirmed.GetState() != reservationv1.ReservationState_RESERVATION_STATE_CONFIRMED {
			t.Fatalf("unexpected confirmation: %v", confirmed)
		}
		assertSeatState(t, ctx, seats, inventoryv1.SeatState_SEAT_STATE_BOOKED)
	}) {
		return
	}

	t.Run("reload confirmed reservation", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		client := newPostgresReservationClient(t, ctx, cfg.Copy(), seats)

		stored, err := client.GetReservation(ctx, get)
		if err != nil {
			t.Fatalf("read after confirmation and restart: %v", err)
		}
		if !proto.Equal(stored.GetReservation(), confirmed) {
			t.Fatalf("read after restart returned %v; want %v", stored.GetReservation(), confirmed)
		}
	})
}

func newPostgresReservationClient(t *testing.T, ctx context.Context, cfg *pgxpool.Config, seats inventoryv1.SeatInventoryServiceClient) reservationv1.ReservationServiceClient {
	t.Helper()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	conn := newConn(t, func(server *grpc.Server) {
		reservationv1.RegisterReservationServiceServer(server, reservation.NewPostgresServer(seats, pool))
	})
	return reservationv1.NewReservationServiceClient(conn)
}

func newReservationTestDatabase(t *testing.T) *pgxpool.Config {
	t.Helper()

	return newServiceTestDatabase(t, "reservation", "RESERVATION_TEST_DSN")
}

func newServiceTestDatabase(t *testing.T, service, dsnEnv string) *pgxpool.Config {
	t.Helper()

	dsn := os.Getenv(dsnEnv)
	if dsn == "" {
		t.Skipf("set %s to run PostgreSQL integration tests", dsnEnv)
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("invalid %s", dsnEnv)
	}
	migrationsDir := filepath.Join("../../db", service)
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

	schema := service + "_test_" + strings.ToLower(rand.Text())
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
	pool, err := pgxpool.NewWithConfig(ctx, testCfg.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	// ReadDir returns entries in filename order, so 001 runs before 002.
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
	return testCfg
}
