package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

func TestMixedReplicaFailover(t *testing.T) {
	base := os.Getenv("SEAT_SCALE_URL")
	stockTarget, bookingsTarget := os.Getenv("SEAT_SCALE_INVENTORY_PROXY"), os.Getenv("SEAT_SCALE_RESERVATION_PROXY")
	project, override, probes := os.Getenv("SEAT_SCALE_PROJECT"), os.Getenv("SEAT_SCALE_OVERRIDE"), os.Getenv("SEAT_SCALE_PROBES")
	if base == "" || stockTarget == "" || bookingsTarget == "" || project == "" || override == "" || probes == "" {
		t.Skip("run tests/e2e/replica-scale.sh mixed")
	}
	if !regexp.MustCompile(`^go-seat-reservation-scale-check-\d+-\d+$`).MatchString(project) {
		t.Fatal("stop replicas only in the disposable Compose project")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 110*time.Second)
	defer cancel()
	compose := func(args ...string) string {
		return dockerOutput(t, ctx, append(replicaComposeArgs(project, override, probes), args...)...)
	}
	const gatewayService = "go-seat-reservation-gateway"
	replicas := func(service, port string, count int) map[string]string {
		t.Helper()

		ids := strings.Fields(compose("ps", "-q", service))
		if len(ids) != count {
			t.Fatalf("%s: got %d running replicas, want %d", service, len(ids), count)
		}
		out := make(map[string]string, count)
		for _, id := range ids {
			inspect := dockerOutput(t, ctx, "inspect", "--format", "{{.Config.StopTimeout}} {{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", id)
			fields := strings.Fields(inspect)
			if len(fields) != 2 || fields[0] != "5" {
				t.Fatalf("%s did not receive Compose's five-second stop grace period: %q", service, inspect)
			}
			out[fields[1]+":"+port] = id
		}

		return out
	}
	stock := dialInventory(t, stockTarget)
	bookings := reservationv1.NewReservationServiceClient(dialReplicaRPC(t, bookingsTarget))
	waitBookingRoutes := func(want map[string]string) {
		t.Helper()

		waitRPCRoutes(t, ctx, want, func(readCtx context.Context) (string, error) {
			var headers metadata.MD
			_, err := bookings.ListReservations(readCtx, &reservationv1.ListReservationsRequest{SessionId: "demo", CustomerId: "route-probe"}, grpc.Header(&headers))

			return firstValue(headers.Get(reservationUpstream)), err
		})
	}

	// With only one replica of each backend, updates caused by direct gRPC
	// writes establish which streams the first Gateway is using.
	beforeStock := replicas(inventoryService, "50051", 1)
	beforeBookings := replicas(reservationService, "50052", 1)
	beforeGateways := replicas(gatewayService, "8080", 1)
	waitInventoryRoutes(t, ctx, stock, beforeStock)
	waitBookingRoutes(beforeBookings)
	first := watchGateway(t, ctx, base)
	first.waitState(t, ctx, "A11", "AVAILABLE")
	if beforeGateways[first.upstream] == "" {
		t.Fatalf("first handshake did not reach the original Gateway: %q", first.upstream)
	}
	bookThrough(t, ctx, stock, first, "A11")
	pin := createReplicaHold(t, ctx, bookings, "A13", "pin-owner")
	first.waitState(t, ctx, "A13", "HELD")
	joinReplicaQueue(t, ctx, bookings, "A13", "pin-queue", 1)
	waitBrowserQueue(t, ctx, first, "pin-queue", "A13", "WAITING")
	if _, err := bookings.ReleaseReservationHold(ctx, &reservationv1.ReleaseReservationHoldRequest{ReservationId: pin, CustomerId: "pin-owner"}); err != nil {
		t.Fatal(err)
	}
	// Resolve the setup queue as BOOKED so no setup Hold can expire during failover.
	waitBrowserQueue(t, ctx, first, "pin-queue", "A13", "OFFERED")
	pinSnapshot := mixedSnapshot(t, ctx, first.url, "pin-queue")
	if len(pinSnapshot.Reservations) != 1 {
		t.Fatalf("could not identify setup offer: %+v", pinSnapshot)
	}
	if _, err := bookings.ConfirmReservation(ctx, &reservationv1.ConfirmReservationRequest{ReservationId: pinSnapshot.Reservations[0].ID, CustomerId: "pin-queue"}); err != nil {
		t.Fatal(err)
	}
	first.waitState(t, ctx, "A13", "BOOKED")

	compose("up", "--no-deps", "--no-build", "--wait", "--wait-timeout", "40",
		"--scale", gatewayService+"=2", "--scale", inventoryService+"=2", "--scale", reservationService+"=2",
		gatewayService, inventoryService, reservationService)
	stocks := replicas(inventoryService, "50051", 2)
	reservations := replicas(reservationService, "50052", 2)
	gateways := replicas(gatewayService, "8080", 2)
	stockVictim := mixedOriginalReplica(t, beforeStock, stocks)
	bookingsVictim := mixedOriginalReplica(t, beforeBookings, reservations)
	_ = mixedOriginalReplica(t, beforeGateways, gateways)
	waitInventoryRoutes(t, ctx, stock, stocks)
	waitBookingRoutes(reservations)
	var other string
	for address := range gateways {
		if address != first.upstream {
			other = address
		}
	}
	waitMixedGateway(t, ctx, base, other)
	second := watchGateway(t, ctx, base)
	if second.upstream != other {
		t.Fatalf("second handshake reached %q, want the other Gateway %q", second.upstream, other)
	}
	second.waitState(t, ctx, "A12", "AVAILABLE")
	observers := []gatewayWatch{first, second}
	t.Logf("2/2/2 ready: original non-reconnecting sockets on distinct Gateway replicas %s and %s", first.upstream, second.upstream)

	const hold = `mutation($input: HoldSeatInput!) { holdSeat(input: $input) { id seatId state expiresAt } }`
	const join = `mutation($input: JoinWaitlistInput!) { joinWaitlist(input: $input) { id seatId state position } }`
	const release = `mutation($input: ReleaseHoldInput!) { releaseHold(input: $input) { id seatId state } }`
	const confirm = `mutation($input: ConfirmReservationInput!) { confirmReservation(input: $input) { id seatId state } }`
	action := func(query, field string, input map[string]string) mixedRecord {
		t.Helper()

		var payload map[string]mixedRecord
		if err := mixedGraph(ctx, first.url, query, map[string]any{"input": input}, &payload); err != nil {
			t.Fatal(err) // A mutation is sent only once, even on a transport error.
		}
		result := payload[field]
		if result.ID == "" || result.SeatID != "A12" {
			t.Fatalf("%s returned unexpected record: %+v", field, result)
		}

		return result
	}
	alice := action(hold, "holdSeat", map[string]string{"sessionId": "demo", "seatId": "A12", "customerId": "alice"})
	if alice.State != "HELD" {
		t.Fatalf("Alice did not acquire the Hold: %+v", alice)
	}
	bob := action(join, "joinWaitlist", map[string]string{"sessionId": "demo", "seatId": "A12", "customerId": "bob"})
	if bob.State != "WAITING" || bob.Position == nil || *bob.Position != 1 {
		t.Fatalf("Bob was not the queue head: %+v", bob)
	}
	for _, w := range observers {
		waitBrowserQueue(t, ctx, w, "bob", "A12", "WAITING")
	}

	stoppedAt := stopMixedReplica(t, ctx, stockVictim)
	stockSurvivor := replicas(inventoryService, "50051", 1)
	mixedAssertStopped(t, stockSurvivor, stockVictim)
	waitInventoryRoutes(t, ctx, stock, stockSurvivor)
	t.Logf("Inventory routing verified on the survivor %v after stop (including the stability window)", time.Since(stoppedAt).Round(time.Millisecond))
	// Direct Inventory writes do not trigger the Gateway's mutation fast path.
	probe, err := stock.HoldSeat(ctx, &inventoryv1.HoldSeatRequest{SessionId: "demo", SeatId: "A14", OperationId: "mixed-inventory-probe"})
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range observers {
		w.waitState(t, ctx, "A14", "HELD")
	}
	if _, err := stock.ConfirmSeat(ctx, &inventoryv1.ConfirmSeatRequest{SessionId: "demo", SeatId: "A14", HoldId: probe.GetHoldId()}); err != nil {
		t.Fatal(err)
	}
	for _, w := range observers {
		w.waitState(t, ctx, "A14", "BOOKED")
	}
	t.Log("stopped the originally watched Inventory: both original sockets received direct Hold and Confirm")

	stoppedAt = stopMixedReplica(t, ctx, bookingsVictim)
	bookingSurvivor := replicas(reservationService, "50052", 1)
	mixedAssertStopped(t, bookingSurvivor, bookingsVictim)
	waitBookingRoutes(bookingSurvivor)
	t.Logf("Reservation routing verified on the survivor %v after stop (including the stability window)", time.Since(stoppedAt).Round(time.Millisecond))
	// Joining then withdrawing emits Reservation-only signals without modifying Inventory.
	const queueProbe = "mixed-reservation-probe"
	entry := joinReplicaQueue(t, ctx, bookings, "A12", queueProbe, 2)
	for _, w := range observers {
		waitBrowserQueue(t, ctx, w, queueProbe, "A12", "WAITING")
	}
	if _, err := bookings.LeaveWaitlist(ctx, &reservationv1.LeaveWaitlistRequest{Id: entry, CustomerId: queueProbe}); err != nil {
		t.Fatal(err)
	}
	for _, w := range observers {
		waitBrowserQueue(t, ctx, w, queueProbe, "A12", "WITHDRAWN")
	}
	t.Log("stopped the originally watched Reservation: both original sockets received direct Join and Leave")

	expires, err := time.Parse(time.RFC3339Nano, alice.ExpiresAt)
	if err != nil || !time.Now().Before(expires) {
		t.Fatalf("fault sequence did not finish inside Alice's original Hold window: expiresAt=%q, err=%v", alice.ExpiresAt, err)
	}
	// The explicit Release must drive the offer, not the natural expiry path.
	released := action(release, "releaseHold", map[string]string{"reservationId": alice.ID, "customerId": "alice"})
	if released.ID != alice.ID || released.State != "RELEASED" {
		t.Fatalf("Alice's original Hold was not released: %+v", released)
	}
	for _, w := range observers {
		waitBrowserQueue(t, ctx, w, "bob", "A12", "OFFERED")
	}
	view := mixedSnapshot(t, ctx, first.url, "bob")
	if len(view.Reservations) != 1 || view.Reservations[0].ID != bob.ID || view.Reservations[0].State != "HELD" {
		t.Fatalf("Bob did not receive one offer with his original queue ID: %+v", view)
	}
	confirmed := action(confirm, "confirmReservation", map[string]string{"reservationId": bob.ID, "customerId": "bob"})
	if confirmed.ID != bob.ID || confirmed.State != "CONFIRMED" {
		t.Fatalf("Bob's offer was not confirmed: %+v", confirmed)
	}
	for _, w := range observers {
		w.waitState(t, ctx, "A12", "BOOKED")
	}
	view = mixedSnapshot(t, ctx, first.url, "bob")
	if len(view.Reservations) != 1 || view.Reservations[0].ID != bob.ID || view.Reservations[0].State != "CONFIRMED" {
		t.Fatalf("Bob does not have exactly one confirmed reservation: %+v", view)
	}
	for address, id := range replicas(gatewayService, "8080", 2) {
		if gateways[address] != id {
			t.Fatal("Gateway was replaced during backend failure")
		}
	}
	const db = "go-seat-reservation-db"
	if operations := compose("exec", "-T", db, "psql", "-XAt", "-U", "postgres", "-d", "inventory_db", "-c",
		`SELECT count(*) FROM inventory_hold_operations WHERE session_id = 'demo' AND seat_id = 'A12' AND hold_id IS NOT NULL`); operations != "2" {
		t.Fatalf("want exactly two successful Inventory operations (initial Hold and one offer), got %q", operations)
	}
	if bookings := compose("exec", "-T", db, "psql", "-XAt", "-U", "postgres", "-d", "reservation_db", "-c",
		`SELECT count(*), count(*) FILTER (WHERE customer_id = 'bob') FROM reservations WHERE session_id = 'demo' AND seat_id = 'A12' AND confirmed`); bookings != "1|1" {
		t.Fatalf("want exactly one confirmed row for Bob, got %q", bookings)
	}
	t.Log("same Hold → FIFO offer → confirmation workflow completed after both stops; both original sockets saw Booked")
}

func stopMixedReplica(t *testing.T, ctx context.Context, id string) time.Time {
	t.Helper()

	dockerOutput(t, ctx, "stop", id) // Honor the container's configured Compose grace period.
	stoppedAt := time.Now()
	if exit := dockerOutput(t, ctx, "inspect", "--format", "{{.State.ExitCode}}", id); exit != "0" {
		t.Fatalf("replica %s did not exit gracefully: code %s", id, exit)
	}

	return stoppedAt
}

func mixedOriginalReplica(t *testing.T, original, expanded map[string]string) string {
	t.Helper()

	for address, id := range original {
		if expanded[address] != id {
			t.Fatalf("expansion replaced original replica %s (%s)", id, address)
		}

		return id
	}
	t.Fatal("missing original replica")

	return ""
}

func mixedAssertStopped(t *testing.T, running map[string]string, stopped string) {
	t.Helper()

	for _, id := range running {
		if id == stopped {
			t.Fatalf("targeted replica %s is still running", id)
		}
	}
}

func waitMixedGateway(t *testing.T, ctx context.Context, base, want string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/", nil)
		if err != nil {
			t.Fatal(err)
		}
		if res, err := http.DefaultClient.Do(req); err == nil {
			_ = res.Body.Close()
			if res.StatusCode == http.StatusOK && gatewayUpstream(res.Header) == want {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("NGINX did not discover Gateway %s: %v", want, ctx.Err())
		case <-ticker.C:
		}
	}
}

type mixedRecord struct {
	ID, SeatID, State, ExpiresAt string
	Position                     *int32
}

func mixedSnapshot(t *testing.T, ctx context.Context, url, customer string) struct{ Reservations []mixedRecord } {
	t.Helper()

	const query = `query($customer: ID!) { session(id:"demo", customerId:$customer) { reservations { id seatId state } } }`
	var data struct {
		Session struct{ Reservations []mixedRecord }
	}
	if err := mixedGraph(ctx, url, query, map[string]any{"customer": customer}, &data); err != nil {
		t.Fatal(err)
	}

	return data.Session
}

func mixedGraph(ctx context.Context, url, query string, variables map[string]any, out any) error {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	body, err := json.Marshal(map[string]any{"query": query, "variables": variables})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	var envelope struct {
		Data   json.RawMessage
		Errors []json.RawMessage
	}
	if err := json.NewDecoder(res.Body).Decode(&envelope); err != nil {
		return fmt.Errorf("GraphQL HTTP %d: %w", res.StatusCode, err)
	}
	if res.StatusCode != http.StatusOK || len(envelope.Errors) != 0 {
		return fmt.Errorf("GraphQL HTTP %d errors: %s", res.StatusCode, envelope.Errors)
	}

	return json.Unmarshal(envelope.Data, out)
}
