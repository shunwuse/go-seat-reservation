package gateway

import (
	"context"
	"errors"
	"time"

	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/gateway/graph/model"
	"github.com/vektah/gqlparser/v2/gqlerror"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (r *Resolver) listReservations(ctx context.Context, sessionID, customerID string) ([]*model.Reservation, error) {
	response, err := r.reservation.ListReservations(ctx, &reservationv1.ListReservationsRequest{
		SessionId: sessionID, CustomerId: customerID,
	})
	if err != nil {
		message, code := "could not load reservations", "INTERNAL_SERVER_ERROR"
		switch status.Code(err) {
		case codes.InvalidArgument:
			message, code = "invalid session or customer ID", "BAD_USER_INPUT"
		case codes.Unavailable, codes.DeadlineExceeded:
			message, code = "reservations temporarily unavailable", "SERVICE_UNAVAILABLE"
		}

		return nil, &gqlerror.Error{Message: message, Extensions: map[string]any{"code": code}}
	}

	reservations := make([]*model.Reservation, 0, len(response.GetReservations()))
	for _, record := range response.GetReservations() {
		reservation, err := reservationModel(record)
		if err != nil {
			return nil, err
		}
		reservations = append(reservations, reservation)
	}

	return reservations, nil
}

func reservationModel(record *reservationv1.Reservation) (*model.Reservation, error) {
	var state model.ReservationState
	switch record.GetState() {
	case reservationv1.ReservationState_RESERVATION_STATE_HELD:
		state = model.ReservationStateHeld
	case reservationv1.ReservationState_RESERVATION_STATE_CONFIRMED:
		state = model.ReservationStateConfirmed
	case reservationv1.ReservationState_RESERVATION_STATE_RELEASED:
		state = model.ReservationStateReleased
	default:
		return nil, errors.New("reservation contains an unsupported state")
	}

	expiresAt := record.GetExpiresAt()
	if !expiresAt.IsValid() {
		return nil, errors.New("reservation contains an invalid expiry")
	}

	return &model.Reservation{
		ID:        record.GetReservationId(),
		SeatID:    record.GetSeatId(),
		State:     state,
		ExpiresAt: expiresAt.AsTime().Format(time.RFC3339Nano),
	}, nil
}
