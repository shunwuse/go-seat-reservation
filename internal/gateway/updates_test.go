package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestSeatUpdatesBroadcastsToConnectedClients(t *testing.T) {
	hub := NewSeatUpdates("demo")
	server := httptest.NewServer(hub)
	t.Cleanup(server.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	url := "ws" + strings.TrimPrefix(server.URL, "http")

	dial := func() *websocket.Conn {
		t.Helper()
		conn, _, err := websocket.Dial(ctx, url+"?sessionId=demo", nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.CloseNow() })
		return conn
	}
	read := func(conn *websocket.Conn) {
		t.Helper()
		kind, data, err := conn.Read(ctx)
		if err != nil || kind != websocket.MessageText || string(data) != seatMapChanged {
			t.Fatalf("got (%v, %s, %v); want a seat invalidation", kind, data, err)
		}
	}

	a, b := dial(), dial()
	read(a)
	read(b)
	hub.Notify()
	read(a)
	read(b)

	conn, response, err := websocket.Dial(ctx, url+"?sessionId=other", nil)
	if conn != nil {
		_ = conn.CloseNow()
	}
	if err == nil || response == nil || response.StatusCode != http.StatusNotFound {
		t.Fatalf("other session: response=%v error=%v; want HTTP 404", response, err)
	}
}

func TestSeatUpdatesCoalescesWithoutBlocking(t *testing.T) {
	hub := NewSeatUpdates("demo")
	slow, unsubscribe := hub.subscribe()
	fast, done := hub.subscribe()
	defer done()

	for range 100 {
		hub.Notify()
		select {
		case <-fast:
		default:
			t.Fatal("a slow subscriber prevented delivery to the fast subscriber")
		}
	}
	if got := len(slow); got != 1 {
		t.Fatalf("slow subscriber queued %d messages; want one pending invalidation", got)
	}
	unsubscribe()
	<-slow
	hub.Notify()
	if len(slow) != 0 {
		t.Fatal("unsubscribed client still received updates")
	}
}
