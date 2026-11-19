package gateway_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/gateway"
	"example.com/seat-reservation/internal/inventory"
	"example.com/seat-reservation/internal/requestlog"
	"example.com/seat-reservation/internal/reservation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func TestRequestLogsCorrelateGraphQLAndGRPC(t *testing.T) {
	logs := &requestLogBuffer{}
	inventoryLogger := requestlog.NewLogger(logs, "inventory")
	reservationLogger := requestlog.NewLogger(logs, "reservation")
	gatewayLogger := requestlog.NewLogger(logs, "gateway")

	inventoryConn := loggedConn(t, requestlog.UnaryServer(inventoryLogger, inventoryv1.SeatInventoryService_ListSeats_FullMethodName), func(s *grpc.Server) {
		inventoryv1.RegisterSeatInventoryServiceServer(s, inventory.NewServer("demo", []string{"A12"}))
	})
	seats := inventoryv1.NewSeatInventoryServiceClient(inventoryConn)
	reservationConn := loggedConn(t, requestlog.UnaryServer(reservationLogger), func(s *grpc.Server) {
		reservationv1.RegisterReservationServiceServer(s, reservation.NewServer(seats))
	})
	h := gateway.GraphQLHandler(gateway.NewResolver(seats, reservationv1.NewReservationServiceClient(reservationConn), nil), gatewayLogger)

	// This uncorrelated call matches the production background poll.
	if _, err := seats.ListSeats(t.Context(), &inventoryv1.ListSeatsRequest{SessionId: "demo"}); err != nil {
		t.Fatal(err)
	}
	if got := logs.snapshot(); got != "" {
		t.Fatalf("successful background poll reached default logs: %s", got)
	}

	created := loggedGraphRequest(t, h, `mutation {
		holdSeat(input: {sessionId:"demo", seatId:"A12", customerId:"private-alice"}) { id }
	}`, nil)
	var hold struct{ HoldSeat struct{ ID string } }
	if err := json.Unmarshal(created.Data, &hold); err != nil || len(created.Errors) != 0 || hold.HoldSeat.ID == "" {
		t.Fatalf("hold failed: %s %v", created.Data, created.Errors)
	}

	const mutation = `mutation PrivateOperation($input: ReleaseHoldInput!) {
		privateAlias: releaseHold(input: $input) { state }
	}`
	release := func(customerID string) graphLogResult {
		return loggedGraphRequest(t, h, mutation, map[string]any{
			"input": map[string]string{"reservationId": hold.HoldSeat.ID, "customerId": customerID},
		})
	}
	denied := release("private-bob")
	if len(denied.Errors) != 1 || denied.Errors[0].Extensions.Code != "NOT_FOUND" {
		t.Fatalf("release by another customer: %+v", denied)
	}

	passed := release("private-alice")
	if len(passed.Errors) != 0 || string(passed.Data) != `{"privateAlias":{"state":"RELEASED"}}` {
		t.Fatalf("release failed: %+v", passed)
	}
	if created.ID == denied.ID || created.ID == passed.ID || denied.ID == passed.ID {
		t.Fatal("separate HTTP requests reused an ID")
	}

	type operation struct{ service, transport, method, status string }
	want := map[string][]operation{
		denied.ID: {
			{"reservation", "grpc", reservationv1.ReservationService_ReleaseReservationHold_FullMethodName, "NotFound"},
			{"gateway", "graphql", "releaseHold", "NOT_FOUND"},
		},
		passed.ID: {
			{"inventory", "grpc", inventoryv1.SeatInventoryService_ReleaseHold_FullMethodName, "OK"},
			{"reservation", "grpc", reservationv1.ReservationService_ReleaseReservationHold_FullMethodName, "OK"},
			{"gateway", "graphql", "releaseHold", "OK"},
		},
	}
	all := logs.snapshot()
	for _, secret := range []string{"private-alice", "private-bob", "PrivateOperation", "privateAlias", hold.HoldSeat.ID, "client-supplied-id"} {
		if strings.Contains(all, secret) {
			t.Fatalf("logs included client data %q", secret)
		}
	}
	decoder := json.NewDecoder(strings.NewReader(all))
	for {
		var entry struct {
			ID                                           string   `json:"request_id"`
			Duration                                     *float64 `json:"duration_ms"`
			Service, Transport, Scope, Operation, Status string
		}
		if err := decoder.Decode(&entry); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if entry.ID == created.ID {
			continue
		}
		remaining := want[entry.ID]
		got := operation{entry.Service, entry.Transport, entry.Operation, entry.Status}
		if len(remaining) == 0 || got != remaining[0] || entry.Scope != "request" || entry.Duration == nil || *entry.Duration < 0 {
			t.Fatalf("unexpected log: %+v; remaining %+v", entry, remaining)
		}
		want[entry.ID] = remaining[1:]
	}
	for id, remaining := range want {
		if len(remaining) != 0 {
			t.Fatalf("request %s missing logs: %+v", id, remaining)
		}
	}
}

type requestLogBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *requestLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.b.Write(p)
}

func (b *requestLogBuffer) snapshot() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.b.String()
}

type graphLogResult struct {
	ID     string
	Data   json.RawMessage
	Errors []struct{ Extensions struct{ Code string } }
}

func loggedGraphRequest(t *testing.T, h http.Handler, query string, variables map[string]any) graphLogResult {
	t.Helper()

	body, err := json.Marshal(map[string]any{"query": query, "variables": variables})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(requestlog.Header, "client-supplied-id")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	result := graphLogResult{ID: rec.Header().Get(requestlog.Header)}
	if rec.Code != http.StatusOK || result.ID == "" || result.ID == "client-supplied-id" {
		t.Fatalf("unexpected HTTP result: %d, request ID %q", rec.Code, result.ID)
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}

	return result
}

func loggedConn(t *testing.T, interceptor grpc.UnaryServerInterceptor, register func(*grpc.Server)) *grpc.ClientConn {
	t.Helper()

	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer(grpc.UnaryInterceptor(interceptor))
	register(server)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	conn, err := grpc.NewClient("passthrough:///test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(requestlog.UnaryClient),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return conn
}
