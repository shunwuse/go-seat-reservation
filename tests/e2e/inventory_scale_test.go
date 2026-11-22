package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const inventoryService = "go-seat-reservation-inventory"
const inventoryUpstream = "x-seat-inventory-upstream"

func TestInventoryScale(t *testing.T) {
	proxy, gateway := os.Getenv("SEAT_SCALE_INVENTORY_PROXY"), os.Getenv("SEAT_SCALE_URL")
	project, override, probes := os.Getenv("SEAT_SCALE_PROJECT"), os.Getenv("SEAT_SCALE_OVERRIDE"), os.Getenv("SEAT_SCALE_PROBES")
	if proxy == "" || gateway == "" || project == "" || override == "" || probes == "" {
		t.Skip("run tests/e2e/replica-scale.sh inventory")
	}
	if !regexp.MustCompile(`^go-seat-reservation-scale-check-\d+-\d+$`).MatchString(project) {
		t.Fatal("scale only the disposable Compose project")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 105*time.Second)
	defer cancel()
	compose := func(args ...string) string {
		return dockerOutput(t, ctx, append(replicaComposeArgs(project, override, probes), args...)...)
	}
	replicas := func(count int) map[string]string {
		t.Helper()

		ids := strings.Fields(compose("ps", "-q", inventoryService))
		if len(ids) != count {
			t.Fatalf("got %d Inventory replicas, want %d", len(ids), count)
		}
		peers := make(map[string]string, count)
		for _, id := range ids {
			upstream := dockerOutput(t, ctx, "inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}:50051", id)
			peers[upstream] = dockerOutput(t, ctx, "port", id, "50051/tcp")
		}

		return peers
	}
	waitListeners := func(count string) {
		t.Helper()

		for range 24 {
			ready := compose("exec", "-T", "go-seat-reservation-db", "psql", "-U", "postgres", "-d", "inventory_db", "-Atc",
				`SELECT count(*) FROM pg_stat_activity WHERE application_name = 'seat-inventory-listener' AND state = 'idle' AND query LIKE 'LISTEN %'`)
			if ready == count {
				return
			}
			time.Sleep(250 * time.Millisecond)
		}
		t.Fatalf("expected %s active PostgreSQL listeners", count)
	}
	scale := func(count string) {
		compose("up", "--no-deps", "--no-build", "--wait", "--wait-timeout", "35", "--scale", inventoryService+"="+count, inventoryService)
	}

	client := dialInventory(t, proxy)
	peers := replicas(1)
	waitListeners("1")
	first, original := watchInventory(t, ctx, client)
	if _, ok := peers[first]; !ok {
		t.Fatalf("initial WatchSeatChanges went to %q, want %v", first, peers)
	}
	browser := watchGateway(t, ctx, gateway)
	browser.waitState(t, ctx, "A11", "AVAILABLE")

	scale("3")
	peers = replicas(3)
	if _, ok := peers[first]; !ok {
		t.Fatal("scale-up replaced the initial Inventory")
	}
	waitListeners("3")
	waitInventoryRoutes(t, ctx, client, peers)
	watches := map[string]changeWatch{first: original}
	for attempt := 0; len(watches) < 3 && attempt < 16; attempt++ {
		address, watch := watchInventory(t, ctx, client)
		if _, ok := peers[address]; !ok {
			t.Fatalf("new stream routed outside the expanded set: %q", address)
		}
		if _, exists := watches[address]; exists {
			watch.cancel()
		} else {
			watches[address] = watch
		}
	}
	if len(watches) != 3 {
		t.Fatal("new gRPC streams did not reach all three replicas")
	}
	t.Log("scale-up: the same gRPC client reached all three Inventory replicas with unary calls and streams")

	// Choose a writer different from the original stream's Inventory. Direct gRPC
	// bypasses Gateway mutation notifications and Reservation entirely.
	reader := dialInventory(t, peers[first])
	var writer inventoryv1.SeatInventoryServiceClient
	for address, target := range peers {
		if address != first {
			writer = dialInventory(t, target)
			break
		}
	}
	_, err := writer.HoldSeat(ctx, &inventoryv1.HoldSeatRequest{SessionId: "demo", SeatId: "A11", OperationId: "scale-expiry"})
	if err != nil {
		t.Fatal(err)
	}
	waitOriginal := func(want inventoryv1.SeatState) {
		t.Helper()

		for {
			original.next(t, ctx)
			seats, err := reader.ListSeats(ctx, &inventoryv1.ListSeatsRequest{SessionId: "demo"})
			if err != nil {
				t.Fatal(err)
			}
			for _, seat := range seats.GetSeats() {
				if seat.GetSeatId() == "A11" && seat.GetState() == want {
					return
				}
			}
		}
	}
	waitOriginal(inventoryv1.SeatState_SEAT_STATE_HELD)
	browser.waitState(t, ctx, "A11", "HELD")
	waitOriginal(inventoryv1.SeatState_SEAT_STATE_AVAILABLE)
	browser.waitState(t, ctx, "A11", "AVAILABLE")
	t.Log("cross-replica Hold and natural expiry reached the original gRPC and browser sockets")

	holdID := raceInventoryReplicas(t, ctx, writer, reader)
	browser.waitState(t, ctx, "A12", "HELD")
	t.Log("direct cross-replica contention had one winner; replay returned its original result")

	scale("1")
	peers = replicas(1)
	waitInventoryRoutes(t, ctx, client, peers)
	for address, watch := range watches {
		if _, alive := peers[address]; alive {
			continue
		}
		select {
		case <-watch.done:
		case <-ctx.Done():
			t.Fatalf("stream on removed Inventory %s did not terminate", address)
		}
	}
	upstream, replacement := watchInventory(t, ctx, client)
	if _, ok := peers[upstream]; !ok {
		t.Fatalf("new stream after scale-down went to removed Inventory %s", upstream)
	}
	if _, err := client.ReleaseHold(ctx, &inventoryv1.ReleaseHoldRequest{SessionId: "demo", SeatId: "A12", HoldId: holdID}); err != nil {
		t.Fatal(err)
	}
	replacement.next(t, ctx)
	browser.waitState(t, ctx, "A12", "AVAILABLE")
	t.Log("scale-down: removed streams ended, new RPCs used the survivor, and the browser stayed connected")

	// Establish which Inventory the Gateway is watching while there is only
	// one possible upstream. Use direct mutations so only Inventory can send
	// these invalidations; the Gateway and Reservation mutation paths are bypassed.
	victim := compose("ps", "-q", inventoryService)
	gatewayID := compose("ps", "-q", "go-seat-reservation-gateway")
	var originalAddress string
	for address, direct := range peers {
		originalAddress = address
		bookThrough(t, ctx, dialInventory(t, direct), browser, "A13")
	}

	scale("2")
	peers = replicas(2)
	waitListeners("2")
	waitInventoryRoutes(t, ctx, client, peers)
	if _, ok := peers[originalAddress]; !ok {
		t.Fatal("adding an Inventory replaced the watched replica")
	}

	// Stop the specific watched replica, not a Compose scale-down that could
	// leave it running. Neither the Gateway nor the browser is restarted.
	dockerOutput(t, ctx, "stop", "--time", "1", victim)
	peers = replicas(1)
	if _, ok := peers[originalAddress]; ok {
		t.Fatal("the watched Inventory is still running")
	}
	waitInventoryRoutes(t, ctx, client, peers)
	for _, direct := range peers {
		// Two successive changes distinguish a live replacement stream from a
		// single snapshot refresh triggered by reconnecting.
		bookThrough(t, ctx, dialInventory(t, direct), browser, "A14")
	}
	if after := compose("ps", "-q", "go-seat-reservation-gateway"); after != gatewayID {
		t.Fatal("the Gateway changed during Inventory failover")
	}
	t.Log("targeted Inventory stop: the same Gateway recovered its watch and the original browser socket saw Hold and Confirm")
}

func bookThrough(t *testing.T, ctx context.Context, client inventoryv1.SeatInventoryServiceClient, browser gatewayWatch, seatID string) {
	t.Helper()

	held, err := client.HoldSeat(ctx, &inventoryv1.HoldSeatRequest{SessionId: "demo", SeatId: seatID, OperationId: "watch-failover-" + seatID})
	if err != nil {
		t.Fatal(err)
	}
	browser.waitState(t, ctx, seatID, "HELD")
	if _, err := client.ConfirmSeat(ctx, &inventoryv1.ConfirmSeatRequest{SessionId: "demo", SeatId: seatID, HoldId: held.GetHoldId()}); err != nil {
		t.Fatal(err)
	}
	browser.waitState(t, ctx, seatID, "BOOKED")
}

func dockerOutput(t *testing.T, ctx context.Context, args ...string) string {
	t.Helper()

	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Dir = "../.."
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("docker %v: %v\n%s", args, err, out)
	}

	return strings.TrimSpace(string(out))
}

func dialInventory(t *testing.T, target string) inventoryv1.SeatInventoryServiceClient {
	t.Helper()

	return inventoryv1.NewSeatInventoryServiceClient(dialReplicaRPC(t, target))
}

func dialReplicaRPC(t *testing.T, target string) *grpc.ClientConn {
	t.Helper()

	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return conn
}

func routedInventory(headers metadata.MD) string {
	values := headers.Get(inventoryUpstream)
	if len(values) != 1 {
		return ""
	}

	return values[0]
}

func waitInventoryRoutes(t *testing.T, ctx context.Context, client inventoryv1.SeatInventoryServiceClient, want map[string]string) {
	t.Helper()

	waitRPCRoutes(t, ctx, want, func(read context.Context) (string, error) {
		var headers metadata.MD
		_, err := client.ListSeats(read, &inventoryv1.ListSeatsRequest{SessionId: "demo"}, grpc.Header(&headers))

		return routedInventory(headers), err
	})
}

func waitRPCRoutes(t *testing.T, ctx context.Context, want map[string]string, readRoute func(context.Context) (string, error)) {
	t.Helper()

	deadline := time.Now().Add(13 * time.Second)
	seen := make(map[string]bool, len(want))
	var cleanSince time.Time
	for time.Now().Before(deadline) {
		read, cancel := context.WithTimeout(ctx, 2*time.Second)
		address, err := readRoute(read)
		cancel()
		if _, ok := want[address]; err == nil && ok {
			if cleanSince.IsZero() {
				cleanSince = time.Now()
			}
			seen[address] = true
			if len(seen) == len(want) && time.Since(cleanSince) >= 2500*time.Millisecond {
				return
			}
		} else {
			cleanSince = time.Time{}
			clear(seen)
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("gRPC routing did not converge: saw %v, expected %v", seen, want)
}

func raceInventoryReplicas(t *testing.T, ctx context.Context, a, b inventoryv1.SeatInventoryServiceClient) string {
	t.Helper()

	type outcome struct {
		index int
		hold  *inventoryv1.HoldSeatResponse
		err   error
	}
	requests := []*inventoryv1.HoldSeatRequest{
		{SessionId: "demo", SeatId: "A12", OperationId: "scale-race-a"},
		{SessionId: "demo", SeatId: "A12", OperationId: "scale-race-b"},
	}
	clients := []inventoryv1.SeatInventoryServiceClient{a, b}
	start, results := make(chan struct{}), make(chan outcome, len(clients))
	for i, client := range clients {
		go func() {
			<-start
			hold, err := client.HoldSeat(ctx, requests[i])
			results <- outcome{i, hold, err}
		}()
	}
	close(start)

	var winner *outcome
	conflicts := 0
	for range clients {
		result := <-results
		switch status.Code(result.err) {
		case codes.OK:
			if winner != nil || result.hold.GetHoldId() == "" {
				t.Fatal("expected just one successful allocation")
			}
			winner = &result
		case codes.FailedPrecondition:
			conflicts++
		default:
			t.Fatalf("unexpected result from replica %d: %v", result.index, result.err)
		}
	}
	if winner == nil || conflicts != 1 {
		t.Fatal("expected one winner and one conflict")
	}
	replayed, err := clients[1-winner.index].HoldSeat(ctx, requests[winner.index])
	if err != nil || !proto.Equal(winner.hold, replayed) {
		t.Fatalf("other Inventory must replay the winner's original ID and expiry: %v, %v", replayed, err)
	}

	return winner.hold.GetHoldId()
}

type changeWatch struct {
	changes <-chan struct{}
	done    <-chan error
	cancel  context.CancelFunc
}

func startChangeWatch(cancel context.CancelFunc, recv func() error) changeWatch {
	changes, done := make(chan struct{}, 1), make(chan error, 1)
	go func() {
		for {
			if err := recv(); err != nil {
				done <- err
				return
			}
			select {
			case changes <- struct{}{}:
			default:
			}
		}
	}()

	return changeWatch{changes, done, cancel}
}

func (w changeWatch) next(t *testing.T, ctx context.Context) {
	t.Helper()

	select {
	case <-w.changes:
	case err := <-w.done:
		t.Fatalf("change stream disconnected: %v", err)
	case <-ctx.Done():
		t.Fatal("no invalidation before deadline")
	}
}

func watchInventory(t *testing.T, ctx context.Context, client inventoryv1.SeatInventoryServiceClient) (string, changeWatch) {
	t.Helper()

	ctx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	stream, err := client.WatchSeatChanges(ctx, &inventoryv1.WatchSeatChangesRequest{SessionId: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	headers, err := stream.Header()
	if err != nil {
		t.Fatal(err)
	}
	watch := startChangeWatch(cancel, func() error {
		_, err := stream.Recv()
		return err
	})
	watch.next(t, ctx) // Initial invalidation is not evidence of a write.

	return routedInventory(headers), watch
}

type gatewayWatch struct {
	changeWatch
	url      string
	upstream string
}

func watchGateway(t *testing.T, ctx context.Context, base string) gatewayWatch {
	t.Helper()

	ctx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	address := "ws" + strings.TrimPrefix(base, "http")
	if os.Getenv("SEAT_SCALE_TRANSPORT") == "graphql" {
		return watchGatewaySubscription(t, ctx, cancel, base, address)
	}
	conn, response, err := websocket.Dial(ctx, address+"/ws?sessionId=demo", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })
	watch := startChangeWatch(cancel, func() error {
		for {
			var frame struct{ Type string }
			if err := wsjson.Read(ctx, conn, &frame); err != nil || frame.Type == "seatMapChanged" {
				return err
			}
		}
	})

	return gatewayWatch{watch, base + "/graphql", gatewayUpstream(response.Header)}
}

func (w gatewayWatch) waitState(t *testing.T, ctx context.Context, id, want string) {
	t.Helper()

	for {
		w.next(t, ctx)
		if got := w.snapshotState(t, ctx, id); got == want {
			return
		}
	}
}

func (w gatewayWatch) snapshotState(t *testing.T, ctx context.Context, id string) string {
	t.Helper()

	const query = `{"query":"{ session(id: \"demo\") { seats { id state } } }"}`
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, w.url, strings.NewReader(query))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()

	var body struct {
		Data struct {
			Session struct {
				Seats []struct{ ID, State string }
			}
		}
		Errors []json.RawMessage
	}
	if err := json.NewDecoder(response.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || len(body.Errors) > 0 {
		t.Fatalf("unexpected snapshot response: HTTP %d, errors=%s", response.StatusCode, body.Errors)
	}
	for _, seat := range body.Data.Session.Seats {
		if seat.ID == id {
			return seat.State
		}
	}
	t.Fatalf("snapshot missing %s", id)

	return ""
}
