package gateway_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const holdMutation = `mutation {holdSeat(input:{sessionId:"demo", seatId:"A12", customerId:"alice"}) {id seatId state expiresAt}}`

func TestGraphQLHoldSeat(t *testing.T) {
	calls := 0
	h := graphHandler(inventoryReader{}, reservationMutator{create: func(req *reservationv1.CreateReservationRequest) (*reservationv1.CreateReservationResponse, error) {
		calls++
		if req.GetSessionId() != "demo" || req.GetSeatId() != "A12" || req.GetCustomerId() != "alice" {
			t.Errorf("unexpected hold: %v", req)
		}
		if calls == 2 {
			return nil, status.Error(codes.FailedPrecondition, "private inventory detail")
		}
		return &reservationv1.CreateReservationResponse{Reservation: sampleReservation(reservationv1.ReservationState_RESERVATION_STATE_HELD)}, nil
	}})
	var out struct {
		HoldSeat struct{ ID, SeatID, State, ExpiresAt string }
	}
	graphRequest(t, h, holdMutation, &out)
	if got := out.HoldSeat; got.ID != "r1" || got.SeatID != "A12" || got.State != "HELD" || got.ExpiresAt != "2030-01-01T00:05:00Z" {
		t.Fatalf("unexpected hold: %+v", got)
	}
	assertGraphError(t, h, holdMutation, "CONFLICT", "seat is no longer available")
}

func TestGraphQLConfirmReservation(t *testing.T) {
	const query = `mutation {confirmReservation(input:{reservationId:"r1", customerId:"alice"}) {id state}}`
	calls := 0
	h := graphHandler(inventoryReader{}, reservationMutator{confirm: func(req *reservationv1.ConfirmReservationRequest) (*reservationv1.ConfirmReservationResponse, error) {
		calls++
		if req.GetReservationId() != "r1" || req.GetCustomerId() != "alice" {
			t.Errorf("unexpected confirmation: %v", req)
		}
		if calls == 2 {
			return nil, status.Error(codes.FailedPrecondition, "private expiry detail")
		}
		return &reservationv1.ConfirmReservationResponse{Reservation: sampleReservation(reservationv1.ReservationState_RESERVATION_STATE_CONFIRMED)}, nil
	}})
	var out struct{ ConfirmReservation struct{ ID, State string } }
	graphRequest(t, h, query, &out)
	if got := out.ConfirmReservation; got.ID != "r1" || got.State != "CONFIRMED" {
		t.Fatalf("unexpected confirmation: %+v", got)
	}
	assertGraphError(t, h, query, "CONFLICT", "the seat hold is no longer valid")
}

func TestGraphQLReleaseHold(t *testing.T) {
	const query = `mutation {releaseHold(input:{reservationId:"r1", customerId:"alice"}) {id state}}`

	calls := 0
	h := graphHandler(inventoryReader{}, reservationMutator{release: func(req *reservationv1.ReleaseReservationHoldRequest) (*reservationv1.ReleaseReservationHoldResponse, error) {
		calls++
		if req.GetReservationId() != "r1" || req.GetCustomerId() != "alice" {
			t.Errorf("unexpected release: %v", req)
		}
		if calls == 2 {
			return nil, status.Error(codes.FailedPrecondition, "private hold detail")
		}

		return &reservationv1.ReleaseReservationHoldResponse{
			Reservation: sampleReservation(reservationv1.ReservationState_RESERVATION_STATE_RELEASED),
		}, nil
	}})

	var out struct{ ReleaseHold struct{ ID, State string } }
	graphRequest(t, h, query, &out)
	if got := out.ReleaseHold; got.ID != "r1" || got.State != "RELEASED" {
		t.Fatalf("unexpected release: %+v", got)
	}

	assertGraphError(t, h, query, "CONFLICT", "the hold is no longer releasable")
}

func sampleReservation(state reservationv1.ReservationState) *reservationv1.Reservation {
	return &reservationv1.Reservation{
		ReservationId: "r1", SeatId: "A12", State: state,
		ExpiresAt: timestamppb.New(time.Date(2030, 1, 1, 0, 5, 0, 0, time.UTC)),
	}
}

func assertGraphError(t *testing.T, h http.Handler, query, code, message string) {
	t.Helper()
	body, err := json.Marshal(map[string]string{"query": query})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var out struct {
		Errors []struct {
			Message    string
			Extensions struct{ Code string }
		}
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || len(out.Errors) != 1 || out.Errors[0].Extensions.Code != code || out.Errors[0].Message != message {
		t.Fatalf("GraphQL response %s; want %s: %s", rec.Body, code, message)
	}
}

type reservationMutator struct {
	reservationv1.ReservationServiceClient
	create  func(*reservationv1.CreateReservationRequest) (*reservationv1.CreateReservationResponse, error)
	confirm func(*reservationv1.ConfirmReservationRequest) (*reservationv1.ConfirmReservationResponse, error)
	release func(*reservationv1.ReleaseReservationHoldRequest) (*reservationv1.ReleaseReservationHoldResponse, error)
}

func (r reservationMutator) CreateReservation(_ context.Context, req *reservationv1.CreateReservationRequest, _ ...grpc.CallOption) (*reservationv1.CreateReservationResponse, error) {
	return r.create(req)
}

func (r reservationMutator) ConfirmReservation(_ context.Context, req *reservationv1.ConfirmReservationRequest, _ ...grpc.CallOption) (*reservationv1.ConfirmReservationResponse, error) {
	return r.confirm(req)
}

func (r reservationMutator) ReleaseReservationHold(_ context.Context, req *reservationv1.ReleaseReservationHoldRequest, _ ...grpc.CallOption) (*reservationv1.ReleaseReservationHoldResponse, error) {
	return r.release(req)
}
