package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const reservationService = "go-seat-reservation-bookings"
const reservationUpstream = "x-seat-reservation-upstream"

func TestReservationScale(t *testing.T) {
	proxy, gateway := os.Getenv("SEAT_SCALE_RESERVATION_PROXY"), os.Getenv("SEAT_SCALE_URL")
	project, override, probes := os.Getenv("SEAT_SCALE_PROJECT"), os.Getenv("SEAT_SCALE_OVERRIDE"), os.Getenv("SEAT_SCALE_PROBES")
	if proxy == "" || gateway == "" || project == "" || override == "" || probes == "" {
		t.Skip("run tests/e2e/replica-scale.sh reservation")
	}
	if !regexp.MustCompile(`^go-seat-reservation-scale-check-\d+-\d+$`).MatchString(project) {
		t.Fatal("scale only the disposable Compose project")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 95*time.Second)
	defer cancel()
	compose := func(args ...string) string {
		return dockerOutput(t, ctx, append([]string{"compose", "-p", project, "-f", "docker-compose.yml", "-f", override, "-f", probes}, args...)...)
	}
	replicas := func(count int) map[string]string {
		t.Helper()

		ids := strings.Fields(compose("ps", "-q", reservationService))
		if len(ids) != count {
			t.Fatalf("got %d Reservation replicas, want %d", len(ids), count)
		}
		peers := make(map[string]string, count)
		for _, id := range ids {
			upstream := dockerOutput(t, ctx, "inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}:50052", id)
			peers[upstream] = dockerOutput(t, ctx, "port", id, "50052/tcp")
		}

		return peers
	}
	scale := func(count string) {
		compose("up", "--no-deps", "--no-build", "--wait", "--wait-timeout", "35", "--scale", reservationService+"="+count, reservationService)
	}
	connect := func(addr string) reservationv1.ReservationServiceClient {
		return reservationv1.NewReservationServiceClient(dialReplicaRPC(t, addr))
	}
	client := connect(proxy)
	waitRoutes := func(peers map[string]string) {
		t.Helper()

		waitRPCRoutes(t, ctx, peers, func(readCtx context.Context) (string, error) {
			var headers metadata.MD
			_, err := client.ListReservations(readCtx, &reservationv1.ListReservationsRequest{SessionId: "demo", CustomerId: "probe"}, grpc.Header(&headers))

			return firstValue(headers.Get(reservationUpstream)), err
		})
	}

	peers := replicas(1)
	waitRoutes(peers)
	stream, err := client.WatchWaitlistChanges(ctx, &reservationv1.WatchWaitlistChangesRequest{SessionId: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	headers, err := stream.Header()
	if err != nil {
		t.Fatal(err)
	}
	first := firstValue(headers.Get(reservationUpstream))
	if _, ok := peers[first]; !ok {
		t.Fatalf("initial watch routed to %q, want %v", first, peers)
	}
	original := startChangeWatch(cancel, func() error {
		_, err := stream.Recv()
		return err
	})
	original.next(t, ctx)
	browser := watchGateway(t, ctx, gateway)
	browser.waitState(t, ctx, "A12", "AVAILABLE")

	scale("3")
	peers = replicas(3)
	waitRoutes(peers)
	if _, ok := peers[first]; !ok {
		t.Fatal("expansion replaced the initial Reservation")
	}
	a := connect(peers[first])
	var others []reservationv1.ReservationServiceClient
	for address, direct := range peers {
		if address != first {
			others = append(others, connect(direct))
		}
	}
	b, c := others[0], others[1]
	t.Log("scale-up: one gRPC client reached all three Reservation replicas")

	owner := createReplicaHold(t, ctx, a, "A12", "owner")
	browser.waitState(t, ctx, "A12", "HELD")
	head := joinReplicaQueue(t, ctx, b, "A12", "head", 1)
	joinReplicaQueue(t, ctx, c, "A12", "tail", 2)
	waitBrowserQueue(t, ctx, browser, "tail", "A12", "WAITING")
	if _, err := a.CreateReservation(ctx, &reservationv1.CreateReservationRequest{SessionId: "demo", SeatId: "A12", CustomerId: "walk-in"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("direct Hold bypassed the queue: %v", err)
	}
	if _, err := c.ReleaseReservationHold(ctx, &reservationv1.ReleaseReservationHoldRequest{ReservationId: owner, CustomerId: "owner"}); err != nil {
		t.Fatal(err)
	}
	waitBrowserQueue(t, ctx, browser, "head", "A12", "OFFERED")
	if _, err := b.ConfirmReservation(ctx, &reservationv1.ConfirmReservationRequest{ReservationId: head, CustomerId: "head"}); err != nil {
		t.Fatal(err)
	}
	waitBrowserQueue(t, ctx, browser, "tail", "A12", "CLOSED")
	result, err := c.ListReservations(ctx, &reservationv1.ListReservationsRequest{SessionId: "demo", CustomerId: "head"})
	if err != nil || len(result.GetReservations()) != 1 || result.GetReservations()[0].GetReservationId() != head {
		t.Fatalf("expected just one promoted reservation on any replica: %v, %v", result, err)
	}
	original.next(t, ctx)
	t.Log("different replicas served Hold, FIFO enrollment, release, promotion, and confirmation")

	scale("1")
	peers = replicas(1)
	waitRoutes(peers)
	victim := compose("ps", "-q", reservationService)
	gatewayID := compose("ps", "-q", "go-seat-reservation-gateway")
	var watched string
	for address, direct := range peers {
		watched = address
		sole := connect(direct)
		createReplicaHold(t, ctx, sole, "A13", "stop-owner")
		browser.waitState(t, ctx, "A13", "HELD")
		joinReplicaQueue(t, ctx, sole, "A13", "before-stop", 1)
		waitBrowserQueue(t, ctx, browser, "before-stop", "A13", "WAITING")
	}
	t.Log("scale-down: only the surviving Reservation served new RPCs")

	scale("2")
	peers = replicas(2)
	waitRoutes(peers)
	if _, ok := peers[watched]; !ok {
		t.Fatal("scaling replaced the watched Reservation")
	}
	dockerOutput(t, ctx, "stop", "--time", "1", victim)
	peers = replicas(1)
	if _, ok := peers[watched]; ok {
		t.Fatal("the watched Reservation is still running")
	}
	waitRoutes(peers)
	for _, direct := range peers {
		survivor := connect(direct)
		entry := joinReplicaQueue(t, ctx, survivor, "A13", "after-stop", 2)
		waitBrowserQueue(t, ctx, browser, "after-stop", "A13", "WAITING")
		if _, err := survivor.LeaveWaitlist(ctx, &reservationv1.LeaveWaitlistRequest{Id: entry, CustomerId: "after-stop"}); err != nil {
			t.Fatal(err)
		}
		waitBrowserQueue(t, ctx, browser, "after-stop", "A13", "WITHDRAWN")
	}
	if after := compose("ps", "-q", "go-seat-reservation-gateway"); after != gatewayID {
		t.Fatal("Gateway must not change during Reservation failover")
	}
	t.Log("targeted Reservation stop: the Gateway restored its watch and the original browser socket saw Join and Leave")
}

func firstValue(values []string) string {
	if len(values) == 1 {
		return values[0]
	}

	return ""
}

func createReplicaHold(t *testing.T, ctx context.Context, client reservationv1.ReservationServiceClient, seat, customer string) string {
	t.Helper()

	result, err := client.CreateReservation(ctx, &reservationv1.CreateReservationRequest{SessionId: "demo", SeatId: seat, CustomerId: customer})
	if err != nil || result.GetReservation().GetReservationId() == "" {
		t.Fatalf("Hold %s for %s: %v, %v", seat, customer, result, err)
	}

	return result.GetReservation().GetReservationId()
}

func joinReplicaQueue(t *testing.T, ctx context.Context, client reservationv1.ReservationServiceClient, seat, customer string, position int32) string {
	t.Helper()

	result, err := client.JoinWaitlist(ctx, &reservationv1.JoinWaitlistRequest{SessionId: "demo", SeatId: seat, CustomerId: customer})
	if err != nil || result.GetEntry().GetPosition() != position {
		t.Fatalf("Join %s for %s at #%d: %v, %v", seat, customer, position, result, err)
	}

	return result.GetEntry().GetId()
}

func waitBrowserQueue(t *testing.T, ctx context.Context, browser gatewayWatch, customer, seat, want string) {
	t.Helper()

	const query = `query($customer: ID!) { session(id: "demo", customerId: $customer) { waitlist { seatId state } } }`
	body, err := json.Marshal(map[string]any{"query": query, "variables": map[string]string{"customer": customer}})
	if err != nil {
		t.Fatal(err)
	}
	for {
		browser.next(t, ctx)
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, browser.url, strings.NewReader(string(body)))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/json")
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		var snapshot struct {
			Data struct {
				Session struct {
					Waitlist []struct{ SeatID, State string }
				}
			}
			Errors []json.RawMessage
		}
		err = json.NewDecoder(response.Body).Decode(&snapshot)
		response.Body.Close()
		if err != nil || response.StatusCode != http.StatusOK || len(snapshot.Errors) != 0 {
			t.Fatalf("bad queue snapshot: HTTP %d, errors=%s, decode=%v", response.StatusCode, snapshot.Errors, err)
		}
		for _, entry := range snapshot.Data.Session.Waitlist {
			if entry.SeatID == seat && entry.State == want {
				return
			}
		}
	}
}
