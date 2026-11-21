package gateway

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func TestSeatSubscriptionScopesInvalidationsAndResyncsAfterReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	updates := NewSessionUpdates("demo", "evening")
	server := httptest.NewServer(testLiveHandler(updates, SubscriptionUpdates))
	defer server.Close()
	url := "ws" + strings.TrimPrefix(server.URL, "http") + "/graphql"

	dial := func() *websocket.Conn {
		t.Helper()

		conn, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{Subprotocols: []string{graphqlSocketProtocol}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.CloseNow() })
		if conn.Subprotocol() != graphqlSocketProtocol {
			t.Fatalf("negotiated %q, want %s", conn.Subprotocol(), graphqlSocketProtocol)
		}
		writeSubscriptionFrame(t, ctx, conn, map[string]string{"type": "connection_init"})
		if frame := readSubscriptionFrame(t, ctx, conn); frame.Type != "connection_ack" {
			t.Fatalf("initialization: %+v", frame)
		}

		return conn
	}
	subscribe := func(conn *websocket.Conn, id, session string) {
		t.Helper()

		writeSubscriptionFrame(t, ctx, conn, map[string]any{
			"id": id, "type": "subscribe", "payload": map[string]any{
				"query":     `subscription($id: ID!) { changed: seatChanges(sessionId: $id) { sessionId } }`,
				"variables": map[string]string{"id": session},
			},
		})
	}
	expect := func(conn *websocket.Conn, id, session string) {
		t.Helper()

		frame := readSubscriptionFrame(t, ctx, conn)
		want := `{"data":{"changed":{"sessionId":"` + session + `"}}}`
		if frame.Type != "next" || frame.ID != id || string(frame.Payload) != want {
			t.Fatalf("got %+v (%s), want %s", frame, frame.Payload, want)
		}
	}

	conn := dial()
	subscribe(conn, "matinee", "demo")
	expect(conn, "matinee", "demo")
	subscribe(conn, "evening", "evening")
	expect(conn, "evening", "evening")
	updates.Notify("demo")
	expect(conn, "matinee", "demo")
	updates.Notify("evening")
	expect(conn, "evening", "evening")

	// Completion removes just that operation. A later notification for demo
	// must not produce a frame ahead of the still-active Evening operation.
	writeSubscriptionFrame(t, ctx, conn, map[string]string{"id": "matinee", "type": "complete"})
	if frame := readSubscriptionFrame(t, ctx, conn); frame.Type != "complete" || frame.ID != "matinee" {
		t.Fatalf("subscription completion: %+v", frame)
	}
	updates.Notify("demo")
	updates.Notify("evening")
	expect(conn, "evening", "evening")

	subscribe(conn, "unknown", "missing")
	frame := readSubscriptionFrame(t, ctx, conn)
	if !strings.Contains(string(frame.Payload), `"code":"NOT_FOUND"`) {
		t.Fatalf("unknown session: %+v (%s)", frame, frame.Payload)
	}
	_ = conn.CloseNow()
	updates.Notify("evening") // Intentionally missed while disconnected.
	conn = dial()
	subscribe(conn, "evening", "evening")
	expect(conn, "evening", "evening")
}

func TestGatewayEnablesOnlyTheSelectedBrowserTransport(t *testing.T) {
	for _, mode := range []BrowserUpdates{SocketUpdates, SubscriptionUpdates} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			server := httptest.NewServer(testLiveHandler(NewSessionUpdates("demo"), mode))
			defer server.Close()

			readConfig, err := http.Get(server.URL + "/live-config.mjs")
			if err != nil {
				t.Fatal(err)
			}
			config := readResponse(t, readConfig)
			if !strings.Contains(config, `"`+string(mode)+`"`) {
				t.Fatalf("wrong browser mode: %s", config)
			}
			url := "ws" + strings.TrimPrefix(server.URL, "http")
			raw, _, err := websocket.Dial(ctx, url+"/ws?sessionId=demo", nil)
			if raw != nil {
				_ = raw.CloseNow()
			}
			if (err == nil) != (mode == SocketUpdates) {
				t.Fatalf("raw WebSocket in %s mode: %v", mode, err)
			}
			graphql, _, err := websocket.Dial(ctx, url+"/graphql", &websocket.DialOptions{Subprotocols: []string{graphqlSocketProtocol}})
			if graphql != nil {
				defer graphql.CloseNow()
			}
			if (err == nil) != (mode == SubscriptionUpdates) {
				t.Fatalf("GraphQL WebSocket in %s mode: %v", mode, err)
			}

			post, err := http.Post(server.URL+"/graphql", "application/json", strings.NewReader(`{"query":"subscription {seatChanges(sessionId:\"demo\") {sessionId}}"}`))
			if err != nil {
				t.Fatal(err)
			}
			if body := readResponse(t, post); !strings.Contains(body, "subscriptions require the GraphQL WebSocket transport") {
				t.Fatalf("POST accepted a subscription: %s", body)
			}
			if mode != SubscriptionUpdates {
				return
			}
			legacy, _, err := websocket.Dial(ctx, url+"/graphql", &websocket.DialOptions{Subprotocols: []string{"graphql-ws"}})
			if err == nil {
				_ = legacy.CloseNow()
				t.Fatal("legacy subprotocol should not be accepted")
			}

			writeSubscriptionFrame(t, ctx, graphql, map[string]string{"type": "connection_init"})
			_ = readSubscriptionFrame(t, ctx, graphql)
			writeSubscriptionFrame(t, ctx, graphql, map[string]any{
				"id": "query", "type": "subscribe", "payload": map[string]string{"query": `query {sessions {id}}`},
			})
			frame := readSubscriptionFrame(t, ctx, graphql)
			if !strings.Contains(string(frame.Payload), "queries and mutations require POST") {
				t.Fatalf("socket accepted a query: %+v (%s)", frame, frame.Payload)
			}
		})
	}
}

func testLiveHandler(updates *SessionUpdates, mode BrowserUpdates) http.Handler {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	return HTTPHandler(NewResolver(nil, nil, nil), updates, logger, nil, mode)
}

type subscriptionFrame struct {
	ID      string
	Type    string
	Payload json.RawMessage
}

func writeSubscriptionFrame(t *testing.T, ctx context.Context, conn *websocket.Conn, frame any) {
	t.Helper()
	if err := wsjson.Write(ctx, conn, frame); err != nil {
		t.Fatal(err)
	}
}

func readSubscriptionFrame(t *testing.T, ctx context.Context, conn *websocket.Conn) subscriptionFrame {
	t.Helper()

	var frame subscriptionFrame
	if err := wsjson.Read(ctx, conn, &frame); err != nil {
		t.Fatal(err)
	}

	return frame
}

func readResponse(t *testing.T, response *http.Response) string {
	t.Helper()
	defer response.Body.Close()

	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}

	return string(body)
}
