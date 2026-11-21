package gateway

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"example.com/seat-reservation/internal/inventory"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"google.golang.org/grpc"
)

// Healthy clients use loopback TCP. A net.Pipe gives the fourth client a
// zero-buffer stream so the experiment controls when a server write stalls.
func TestSlowBrowserTransport(t *testing.T) {
	rounds := 6
	if os.Getenv("SEAT_SLOW_CLIENT_EXPERIMENT") == "1" {
		rounds = 160
	}
	for _, mode := range []BrowserUpdates{SocketUpdates, SubscriptionUpdates} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
			defer cancel()
			updates := NewSessionUpdates("demo")
			stock := inventory.NewServer("demo", []string{"A12"})
			resolver := NewResolver(slowTestInventory{server: stock}, nil, nil)
			handler := HTTPHandler(resolver, updates, slog.New(slog.NewTextHandler(io.Discard, nil)), nil, mode)
			handled := make(chan struct{})
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("X-Slow-Client-Probe") == "1" {
					defer close(handled)
				}
				handler.ServeHTTP(w, r)
			}))
			wire, peer := net.Pipe()
			stall := make(chan time.Time, 1)
			pipe := &slowProbeConn{Conn: wire, started: stall}
			server.Listener = &slowProbeListener{Listener: server.Listener, first: pipe}
			server.Start()
			defer server.Close()
			defer peer.Close()

			healthy := make([]*websocket.Conn, 3)
			for i := range healthy {
				healthy[i] = openSlowTestClient(t, ctx, server.URL, mode, nil)
			}
			if state := slowTestSeatState(t, ctx, server); state != "AVAILABLE" {
				t.Fatalf("initial state = %s", state)
			}
			var before, during runtime.MemStats
			var baselineGoroutines int
			round := func() time.Duration {
				t.Helper()

				start := time.Now()
				updates.Notify("demo")
				readCtx, stop := context.WithTimeout(ctx, 750*time.Millisecond)
				defer stop()
				for _, conn := range healthy {
					readSlowTestUpdate(t, readCtx, conn, mode)
				}

				return time.Since(start)
			}
			sample := func() []time.Duration {
				results := make([]time.Duration, rounds)
				for i := range results {
					time.Sleep(2 * time.Millisecond)
					results[i] = round()
				}

				return results
			}
			baseline := sample()
			runtime.ReadMemStats(&before)
			baselineGoroutines = runtime.NumGoroutine()

			client := &http.Client{Transport: &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
				return peer, nil
			}}}
			openSlowTestClient(t, ctx, server.URL, mode, client) // Stop reading after the first update.
			pipe.arm.Store(true)
			round()
			var blockedAt time.Time
			select {
			case blockedAt = <-stall:
			case <-time.After(time.Second):
				t.Fatal("the next slow-client write did not start")
			}

			loaded := sample()
			if !pipe.blocked.Load() {
				t.Fatal("the stalled write did not span the measurement window")
			}
			runtime.ReadMemStats(&during)
			t.Logf("slowest of %d readers, %d samples: p95 baseline=%v blocked=%v; live connections 3→4; heap=%d→%d bytes; goroutines=%d→%d", len(healthy), rounds,
				slowTestP95(baseline), slowTestP95(loaded), before.HeapAlloc, during.HeapAlloc, baselineGoroutines, runtime.NumGoroutine())

			cleanupBy := blockedAt.Add(browserUpdateWriteTimeout + time.Second)
			if err := peer.SetReadDeadline(cleanupBy); err != nil {
				t.Fatal(err)
			}
			select {
			case <-handled:
				t.Logf("slow handler exited after %v of write backpressure (4→3 live connections)", time.Since(blockedAt).Round(time.Millisecond))
			case <-time.After(time.Until(cleanupBy)):
				t.Fatal("slow handler remained open past the write timeout")
			}
			if n, err := peer.Read(make([]byte, 1)); n != 0 || err != io.EOF {
				t.Fatalf("server did not close the stalled socket: read %d, %v", n, err)
			}
			round() // All three healthy connections still receive updates.

			if _, err := stock.HoldSeat(ctx, &inventoryv1.HoldSeatRequest{SessionId: "demo", SeatId: "A12"}); err != nil {
				t.Fatal(err)
			}
			updates.Notify("demo") // The disconnected client misses this invalidation.
			openSlowTestClient(t, ctx, server.URL, mode, nil)
			if state := slowTestSeatState(t, ctx, server); state != "HELD" {
				t.Fatalf("state after reconnect and snapshot = %s", state)
			}
		})
	}
}

type slowTestInventory struct {
	inventoryv1.SeatInventoryServiceClient
	server *inventory.Server
}

func (i slowTestInventory) ListSeats(ctx context.Context, req *inventoryv1.ListSeatsRequest, _ ...grpc.CallOption) (*inventoryv1.ListSeatsResponse, error) {
	return i.server.ListSeats(ctx, req)
}

type slowProbeListener struct {
	net.Listener
	first net.Conn
}

func (l *slowProbeListener) Accept() (net.Conn, error) {
	if conn := l.first; conn != nil {
		l.first = nil
		return conn, nil
	}

	return l.Listener.Accept()
}

type slowProbeConn struct {
	net.Conn
	arm     atomic.Bool
	blocked atomic.Bool
	started chan<- time.Time
}

func (c *slowProbeConn) Write(p []byte) (int, error) {
	if c.arm.Swap(false) {
		c.blocked.Store(true)
		defer c.blocked.Store(false)
		c.started <- time.Now()
	}

	return c.Conn.Write(p)
}

func openSlowTestClient(t *testing.T, ctx context.Context, base string, mode BrowserUpdates, client *http.Client) *websocket.Conn {
	t.Helper()

	url := "ws" + strings.TrimPrefix(base, "http")
	options := &websocket.DialOptions{HTTPClient: client}
	if client != nil {
		options.HTTPHeader = http.Header{"X-Slow-Client-Probe": []string{"1"}}
	}
	if mode == SubscriptionUpdates {
		url += "/graphql"
		options.Subprotocols = []string{graphqlSocketProtocol}
	} else {
		url += "/ws?sessionId=demo"
	}
	conn, _, err := websocket.Dial(ctx, url, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })
	if mode == SubscriptionUpdates {
		writeSubscriptionFrame(t, ctx, conn, map[string]string{"type": "connection_init"})
		if frame := readSubscriptionFrame(t, ctx, conn); frame.Type != "connection_ack" {
			t.Fatalf("initialization: %+v", frame)
		}
		writeSubscriptionFrame(t, ctx, conn, map[string]any{"type": "subscribe", "id": "seat", "payload": map[string]string{
			"query": `subscription { seatChanges(sessionId:"demo") { sessionId } }`,
		}})
	}
	readSlowTestUpdate(t, ctx, conn, mode)

	return conn
}

func readSlowTestUpdate(t *testing.T, ctx context.Context, conn *websocket.Conn, mode BrowserUpdates) {
	t.Helper()

	if mode == SocketUpdates {
		_, data, err := conn.Read(ctx)
		if err != nil || string(data) != seatMapChanged {
			t.Fatalf("read update: %s (%v)", data, err)
		}

		return
	}
	for {
		frame := readSubscriptionFrame(t, ctx, conn)
		if frame.Type == "ping" {
			if err := wsjson.Write(ctx, conn, map[string]any{"type": "pong", "payload": frame.Payload}); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if frame.Type != "next" || frame.ID != "seat" || string(frame.Payload) != `{"data":{"seatChanges":{"sessionId":"demo"}}}` {
			t.Fatalf("bad update: %+v (%s)", frame, frame.Payload)
		}

		return
	}
}

func slowTestSeatState(t *testing.T, ctx context.Context, server *httptest.Server) string {
	t.Helper()

	const query = `{"query":"{ session(id:\"demo\") { seats { id state } } }"}`
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/graphql", strings.NewReader(query))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var result struct {
		Data struct {
			Session struct{ Seats []struct{ ID, State string } }
		}
		Errors []json.RawMessage
	}
	err = json.NewDecoder(res.Body).Decode(&result)
	seats := result.Data.Session.Seats
	if err != nil || res.StatusCode != http.StatusOK || len(result.Errors) != 0 || len(seats) != 1 || seats[0].ID != "A12" {
		t.Fatalf("invalid snapshot: HTTP %d, %v, %v", res.StatusCode, result, err)
	}

	return seats[0].State
}

func slowTestP95(samples []time.Duration) time.Duration {
	slices.Sort(samples)

	return samples[(len(samples)*95+99)/100-1]
}
