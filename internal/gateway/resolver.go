package gateway

import (
	"context"
	"errors"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/gateway/graph"
	"example.com/seat-reservation/internal/gateway/graph/model"
	"example.com/seat-reservation/internal/sessioncatalog"
	"github.com/99designs/gqlgen/graphql"
	"github.com/vektah/gqlparser/v2/gqlerror"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Resolver struct {
	inventory          inventoryv1.SeatInventoryServiceClient
	reservation        reservationv1.ReservationServiceClient
	reservationChanged func(sessionID string)
	updates            *SessionUpdates
}

func NewResolver(inventory inventoryv1.SeatInventoryServiceClient, reservation reservationv1.ReservationServiceClient, reservationChanged func(string)) *Resolver {
	return &Resolver{inventory: inventory, reservation: reservation, reservationChanged: reservationChanged}
}

func (r *Resolver) Query() graph.QueryResolver {
	return r
}

func (r *Resolver) Sessions(_ context.Context) ([]*model.SessionSummary, error) {
	catalog := sessioncatalog.All()
	sessions := make([]*model.SessionSummary, 0, len(catalog))
	for _, entry := range catalog {
		sessions = append(sessions, &model.SessionSummary{ID: entry.ID, Name: entry.Name})
	}

	return sessions, nil
}

func (r *Resolver) Session(ctx context.Context, id string, customerID *string) (*model.Session, error) {
	response, err := r.inventory.ListSeats(ctx, &inventoryv1.ListSeatsRequest{SessionId: id})
	if err != nil {
		return nil, seatMapError(err)
	}

	seats := make([]*model.Seat, 0, len(response.GetSeats()))
	for _, seat := range response.GetSeats() {
		var state model.SeatState
		switch seat.GetState() {
		case inventoryv1.SeatState_SEAT_STATE_AVAILABLE:
			state = model.SeatStateAvailable
		case inventoryv1.SeatState_SEAT_STATE_HELD:
			state = model.SeatStateHeld
		case inventoryv1.SeatState_SEAT_STATE_BOOKED:
			state = model.SeatStateBooked
		default:
			return nil, errors.New("seat map contains an unsupported seat state")
		}

		seats = append(seats, &model.Seat{ID: seat.GetSeatId(), State: state})
	}

	session := &model.Session{ID: id, Seats: seats}
	if customerID == nil {
		return session, nil
	}

	if requested(ctx, "reservations") {
		reservations, err := r.listReservations(ctx, id, *customerID)
		if err != nil {
			return nil, err
		}

		session.Reservations = reservations
	}
	if requested(ctx, "waitlist") {
		entries, err := r.listWaitlist(ctx, id, *customerID)
		if err != nil {
			return nil, err
		}

		session.Waitlist = entries
	}

	return session, nil
}

func requested(ctx context.Context, field string) bool {
	return graphql.GetFieldContext(ctx) == nil || graphql.FieldRequested(ctx, field)
}

func seatMapError(err error) error {
	message, code := "could not load the seat map", "INTERNAL_SERVER_ERROR"

	switch status.Code(err) {
	case codes.InvalidArgument:
		message, code = "invalid session ID", "BAD_USER_INPUT"
	case codes.NotFound:
		message, code = "session not found", "NOT_FOUND"
	case codes.Unavailable, codes.DeadlineExceeded:
		message, code = "seat map temporarily unavailable", "SERVICE_UNAVAILABLE"
	}

	return &gqlerror.Error{Message: message, Extensions: map[string]any{"code": code}}
}
