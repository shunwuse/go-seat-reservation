package gateway_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/gateway"
	"example.com/seat-reservation/internal/gateway/graph"
	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/handler/transport"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestSessionAggregatesSelectedReservations(t *testing.T) {
	inventory := inventoryReader{SeatInventoryServiceClient: nil}
	var calls int
	reservations := reservationReader{list: func(req *reservationv1.ListReservationsRequest) *reservationv1.ListReservationsResponse {
		calls++
		if req.GetSessionId() != "demo" || req.GetCustomerId() != "alice" {
			t.Errorf("unexpected reservation filter: %v", req)
		}
		return &reservationv1.ListReservationsResponse{Reservations: []*reservationv1.Reservation{{
			ReservationId: "r1", SeatId: "A12", State: reservationv1.ReservationState_RESERVATION_STATE_HELD,
			ExpiresAt: timestamppb.New(time.Date(2030, 1, 1, 0, 5, 0, 0, time.UTC)),
		}}}
	}}
	h := graphHandler(inventory, reservations)
	var out struct {
		Session struct {
			Seats []struct{ ID, State string }
			Mine  []struct{ ID, SeatID, State, ExpiresAt string }
		}
	}
	graphRequest(t, h, `{session(id:"demo", customerId:"alice") {seats{id state} mine:reservations{id seatId state expiresAt}}}`, &out)
	if seats := out.Session.Seats; len(seats) != 1 || seats[0].ID != "A12" || seats[0].State != "HELD" {
		t.Fatalf("unexpected seats: %+v", seats)
	}
	if mine := out.Session.Mine; len(mine) != 1 || mine[0].ID != "r1" || mine[0].SeatID != "A12" || mine[0].State != "HELD" || mine[0].ExpiresAt != "2030-01-01T00:05:00Z" {
		t.Fatalf("unexpected reservations: %+v", mine)
	}
	var data json.RawMessage
	graphRequest(t, h, `{session(id:"demo", customerId:"alice") {seats{id}}}`, &data)
	graphRequest(t, h, `{session(id:"demo") {reservations{id}}}`, &data)
	if calls != 1 {
		t.Fatalf("Reservation received %d calls; want only the scoped selection", calls)
	}
}

func graphHandler(inventory inventoryv1.SeatInventoryServiceClient, reservations reservationv1.ReservationServiceClient) http.Handler {
	h := handler.New(graph.NewExecutableSchema(graph.Config{Resolvers: gateway.NewResolver(inventory, reservations, nil)}))
	h.AddTransport(transport.POST{})
	return h
}

func graphRequest(t *testing.T, handler http.Handler, query string, dst any) {
	t.Helper()
	body, err := json.Marshal(map[string]string{"query": query})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	var out struct {
		Data   json.RawMessage
		Errors []json.RawMessage
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || rec.Code != http.StatusOK || len(out.Errors) != 0 {
		t.Fatalf("GraphQL response: HTTP %d %s (%v)", rec.Code, rec.Body.String(), err)
	}
	if err := json.Unmarshal(out.Data, dst); err != nil {
		t.Fatal(err)
	}
}

type inventoryReader struct {
	inventoryv1.SeatInventoryServiceClient
}

func (inventoryReader) ListSeats(context.Context, *inventoryv1.ListSeatsRequest, ...grpc.CallOption) (*inventoryv1.ListSeatsResponse, error) {
	return &inventoryv1.ListSeatsResponse{Seats: []*inventoryv1.Seat{{SeatId: "A12", State: inventoryv1.SeatState_SEAT_STATE_HELD}}}, nil
}

type reservationReader struct {
	reservationv1.ReservationServiceClient
	list func(*reservationv1.ListReservationsRequest) *reservationv1.ListReservationsResponse
}

func (r reservationReader) ListReservations(_ context.Context, req *reservationv1.ListReservationsRequest, _ ...grpc.CallOption) (*reservationv1.ListReservationsResponse, error) {
	return r.list(req), nil
}
