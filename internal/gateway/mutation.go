package gateway

import (
	"context"

	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/gateway/graph"
	"example.com/seat-reservation/internal/gateway/graph/model"
	"github.com/vektah/gqlparser/v2/gqlerror"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (r *Resolver) Mutation() graph.MutationResolver {
	return r
}

func (r *Resolver) HoldSeat(ctx context.Context, input model.HoldSeatInput) (*model.Reservation, error) {
	response, err := r.reservation.CreateReservation(ctx, &reservationv1.CreateReservationRequest{
		SessionId: input.SessionID, SeatId: input.SeatID, CustomerId: input.CustomerID,
	})
	if err != nil {
		return nil, mutationError(err, "could not hold the seat", "seat is no longer available")
	}

	return r.reservationMutationResult(response.GetReservation())
}

func (r *Resolver) ConfirmReservation(ctx context.Context, input model.ConfirmReservationInput) (*model.Reservation, error) {
	response, err := r.reservation.ConfirmReservation(ctx, &reservationv1.ConfirmReservationRequest{
		ReservationId: input.ReservationID, CustomerId: input.CustomerID,
	})
	if err != nil {
		return nil, mutationError(err, "could not confirm the reservation", "the seat hold is no longer valid")
	}

	return r.reservationMutationResult(response.GetReservation())
}

func (r *Resolver) ReleaseHold(ctx context.Context, input model.ReleaseHoldInput) (*model.Reservation, error) {
	response, err := r.reservation.ReleaseReservationHold(ctx, &reservationv1.ReleaseReservationHoldRequest{
		ReservationId: input.ReservationID, CustomerId: input.CustomerID,
	})
	if err != nil {
		return nil, mutationError(err, "could not release the hold", "the hold is no longer releasable")
	}

	return r.reservationMutationResult(response.GetReservation())
}

func (r *Resolver) JoinWaitlist(ctx context.Context, input model.JoinWaitlistInput) (*model.WaitlistEntry, error) {
	response, err := r.reservation.JoinWaitlist(ctx, &reservationv1.JoinWaitlistRequest{
		SessionId: input.SessionID, SeatId: input.SeatID, CustomerId: input.CustomerID,
	})
	if err != nil {
		return nil, mutationError(err, "could not join the waitlist", "only another customer's held seat can be joined")
	}

	return waitlistModel(response.GetEntry())
}

func (r *Resolver) LeaveWaitlist(ctx context.Context, input model.LeaveWaitlistInput) (*model.WaitlistEntry, error) {
	response, err := r.reservation.LeaveWaitlist(ctx, &reservationv1.LeaveWaitlistRequest{
		Id: input.EntryID, CustomerId: input.CustomerID,
	})
	if err != nil {
		return nil, mutationError(err, "could not leave the waitlist", "the entry is no longer waiting; release an active offer from your reservations")
	}

	return waitlistModel(response.GetEntry())
}

func (r *Resolver) reservationMutationResult(record *reservationv1.Reservation) (*model.Reservation, error) {
	reservation, err := reservationModel(record)
	if err != nil {
		return nil, err
	}

	// Inventory can notify before Reservation finishes writing. Invalidate again
	// now so snapshots with a customer reservation don't remain at the old state.
	if r.reservationChanged != nil {
		r.reservationChanged(record.GetSessionId())
	}

	return reservation, nil
}

func mutationError(err error, fallback, conflict string) error {
	message, code := fallback, "INTERNAL_SERVER_ERROR"

	switch status.Code(err) {
	case codes.InvalidArgument:
		message, code = "invalid reservation input", "BAD_USER_INPUT"
	case codes.NotFound:
		message, code = "seat, session, or reservation not found", "NOT_FOUND"
	case codes.FailedPrecondition:
		message, code = conflict, "CONFLICT"
	case codes.Unavailable, codes.DeadlineExceeded:
		message, code = "reservation service temporarily unavailable", "SERVICE_UNAVAILABLE"
	}

	return &gqlerror.Error{Message: message, Extensions: map[string]any{"code": code}}
}
