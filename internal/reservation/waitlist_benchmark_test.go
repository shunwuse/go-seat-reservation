package reservation_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/inventory"
	"example.com/seat-reservation/internal/reservation"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
)

const controlSeat = "CONTROL"
const burstWaiter = "burst-waiter"

// TestWaitlistBurstPerformance is opt-in because it provisions and times two
// PostgreSQL schemas. It asserts completion, not a machine-specific SLA.
func TestWaitlistBurstPerformance(t *testing.T) {
	if os.Getenv("WAITLIST_BENCHMARK") != "1" {
		t.Skip("set WAITLIST_BENCHMARK=1 and both PostgreSQL test DSNs")
	}
	for _, key := range []string{"INVENTORY_TEST_DSN", "RESERVATION_TEST_DSN"} {
		if os.Getenv(key) == "" {
			t.Fatalf("%s is required", key)
		}
	}

	inventoryPool := burstPool(t, "inventory", "INVENTORY_TEST_DSN")
	reservationPool := burstPool(t, "reservation", "RESERVATION_TEST_DSN")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	sessions := []string{"demo", "evening"}
	seatIDs := make([]string, 0, 48)
	for row := 'A'; row <= 'F'; row++ {
		for number := 11; number <= 18; number++ {
			seatIDs = append(seatIDs, fmt.Sprintf("%c%d", row, number))
		}
	}
	var servers []*inventory.Server
	for _, id := range sessions {
		ids := slices.Clone(seatIDs)
		if id == "demo" {
			ids = append(ids, controlSeat)
		}
		server, err := inventory.NewPostgresServer(ctx, inventoryPool, id, ids)
		if err != nil {
			t.Fatal(err)
		}
		servers = append(servers, server)
	}

	seats := waitlistInventoryClient(t, inventory.NewSessionServer(servers...))
	service := reservation.NewPostgresServer(seats, reservationPool)
	client := reservationv1.NewReservationServiceClient(newConn(t, func(server *grpc.Server) {
		reservationv1.RegisterReservationServiceServer(server, service)
	}))
	for _, sessionID := range sessions {
		for _, seatID := range seatIDs {
			_, err := client.CreateReservation(ctx, &reservationv1.CreateReservationRequest{
				SessionId: sessionID, SeatId: seatID, CustomerId: "initial-owner",
			})
			if err != nil {
				t.Fatal(err)
			}
			_, err = client.JoinWaitlist(ctx, &reservationv1.JoinWaitlistRequest{
				SessionId: sessionID, SeatId: seatID, CustomerId: burstWaiter,
			})
			if err != nil {
				t.Fatal(err)
			}
		}
	}

	baseline, err := sampleControlHolds(ctx, client)
	if err != nil {
		t.Fatal(err)
	}

	// Align the existing Inventory holds to one real deadline without waiting
	// 30 seconds or counting the overhead of 96 simultaneous Release RPCs.
	expires := time.Now().Add(800 * time.Millisecond)
	rows, err := inventoryPool.Exec(ctx, `UPDATE inventory_seats SET expires_at = $1 WHERE hold_id IS NOT NULL`, expires)
	if err != nil || rows.RowsAffected() != 96 {
		t.Fatalf("align 96 holds: %v %v", rows, err)
	}
	startWaitlistWorker(t, service)

	timer := time.NewTimer(time.Until(expires))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-timer.C:
	}

	control := make(chan []time.Duration, 1)
	controlErr := make(chan error, 1)
	go func() {
		samples, err := sampleControlHolds(ctx, client)
		control <- samples
		controlErr <- err
	}()

	offerCtx, stopObserving := context.WithTimeout(ctx, 5*time.Second)
	defer stopObserving()
	offers, err := observeBurstOffers(offerCtx, client, sessions, expires)
	if err != nil {
		t.Fatal(err)
	}
	during := <-control
	if err := <-controlErr; err != nil {
		t.Fatal(err)
	}

	t.Logf("offers n=%d %s; control baseline n=%d %s; control during burst n=%d %s",
		len(offers), timingSummary(offers), len(baseline), timingSummary(baseline), len(during), timingSummary(during))
}

func burstPool(t *testing.T, service, env string) *pgxpool.Pool {
	t.Helper()

	cfg := newServiceTestDatabase(t, service, env)
	cfg.MaxConns = 8
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	return pool
}

func sampleControlHolds(ctx context.Context, client reservationv1.ReservationServiceClient) ([]time.Duration, error) {
	const customerID = "control-customer"
	const count = 32
	ticker := time.NewTicker(12 * time.Millisecond)
	defer ticker.Stop()

	var samples []time.Duration
	for range count {
		start := time.Now()
		hold, err := client.CreateReservation(ctx, &reservationv1.CreateReservationRequest{
			SessionId: "demo", SeatId: controlSeat, CustomerId: customerID,
		})
		if err != nil {
			return nil, err
		}
		samples = append(samples, time.Since(start))
		_, err = client.ReleaseReservationHold(ctx, &reservationv1.ReleaseReservationHoldRequest{
			ReservationId: hold.GetReservation().GetReservationId(), CustomerId: customerID,
		})
		if err != nil {
			return nil, err
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}

	return samples, nil
}

func observeBurstOffers(ctx context.Context, client reservationv1.ReservationServiceClient, sessions []string, expires time.Time) ([]time.Duration, error) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	type seatKey struct{ session, seat string }
	seen := make(map[seatKey]string)
	var delays []time.Duration
	for {
		for _, session := range sessions {
			result, err := client.ListReservations(ctx, &reservationv1.ListReservationsRequest{SessionId: session, CustomerId: burstWaiter})
			if err != nil {
				return nil, fmt.Errorf("observed %d/96 offers: %w", len(seen), err)
			}
			elapsed := time.Since(expires)
			for _, record := range result.GetReservations() {
				key := seatKey{session, record.GetSeatId()}
				if record.GetState() != reservationv1.ReservationState_RESERVATION_STATE_HELD {
					return nil, fmt.Errorf("unexpected offer state for %v: %s", key, record.GetState())
				}
				if id, exists := seen[key]; !exists {
					seen[key] = record.GetReservationId()
					delays = append(delays, elapsed)
				} else if id != record.GetReservationId() {
					return nil, fmt.Errorf("multiple offers for %v", key)
				}
			}
		}
		if len(seen) == 96 {
			return delays, nil
		}

		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("observed %d/96 offers: %w", len(seen), ctx.Err())
		case <-ticker.C:
		}
	}
}

func timingSummary(samples []time.Duration) string {
	ordered := slices.Clone(samples)
	slices.Sort(ordered)
	at := func(percent int) time.Duration {
		return ordered[(len(ordered)*percent+99)/100-1].Round(100 * time.Microsecond)
	}

	return fmt.Sprintf("p50=%s p95=%s max=%s", at(50), at(95), at(100))
}
