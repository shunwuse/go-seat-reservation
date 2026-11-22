package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func replicaComposeArgs(project, override, probes string) []string {
	args := []string{"compose", "-p", project, "-f", "docker-compose.yml"}
	if os.Getenv("SEAT_SCALE_TRANSPORT") == "graphql" {
		args = append(args, "-f", "compose.subscriptions.yml")
	}

	return append(args, "-f", override, "-f", probes)
}

// This wire client never reconnects its WebSocket. Backend failure tests must
// receive the new invalidations on the connection they already opened.
func watchGatewaySubscription(t *testing.T, ctx context.Context, cancel context.CancelFunc, base, address string) gatewayWatch {
	t.Helper()

	const protocol = "graphql-transport-ws"
	conn, response, err := websocket.Dial(ctx, address+"/graphql", &websocket.DialOptions{Subprotocols: []string{protocol}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })
	if conn.Subprotocol() != protocol {
		t.Fatalf("negotiated %q, want %s", conn.Subprotocol(), protocol)
	}
	if err := wsjson.Write(ctx, conn, map[string]string{"type": "connection_init"}); err != nil {
		t.Fatal(err)
	}

	const operationID = "scale-seat-changes"
	acknowledged := false
	watch := startChangeWatch(cancel, func() error {
		for {
			var frame struct {
				Type, ID string
				Payload  json.RawMessage
			}
			if err := wsjson.Read(ctx, conn, &frame); err != nil {
				return err
			}
			switch frame.Type {
			case "ping":
				if err := wsjson.Write(ctx, conn, map[string]any{"type": "pong", "payload": frame.Payload}); err != nil {
					return err
				}
			case "connection_ack":
				if acknowledged {
					return fmt.Errorf("duplicate GraphQL connection_ack")
				}
				acknowledged = true
				if err := wsjson.Write(ctx, conn, map[string]any{
					"id": operationID, "type": "subscribe", "payload": map[string]string{
						"query": `subscription { seatChanges(sessionId: "demo") { sessionId } }`,
					},
				}); err != nil {
					return err
				}
			case "next":
				var result struct {
					Data   struct{ SeatChanges struct{ SessionID string } }
					Errors []json.RawMessage
				}
				if err := json.Unmarshal(frame.Payload, &result); err != nil {
					return err
				}
				if !acknowledged || frame.ID != operationID || len(result.Errors) != 0 || result.Data.SeatChanges.SessionID != "demo" {
					return fmt.Errorf("unexpected seat subscription result %q: %s", frame.ID, frame.Payload)
				}

				return nil
			case "error", "complete":
				return fmt.Errorf("seat subscription ended with %s: %s", frame.Type, frame.Payload)
			}
		}
	})

	return gatewayWatch{watch, base + "/graphql", gatewayUpstream(response.Header)}
}

func gatewayUpstream(headers http.Header) string {
	// Nginx can list failed upstream attempts before the one that replied.
	addresses := strings.Split(headers.Get("X-Seat-Gateway-Upstream"), ",")

	return strings.TrimSpace(addresses[len(addresses)-1])
}
