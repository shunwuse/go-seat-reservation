package gateway

import (
	"context"
	"errors"

	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/gateway/graph/model"
)

func (r *Resolver) listWaitlist(ctx context.Context, sessionID, customerID string) ([]*model.WaitlistEntry, error) {
	response, err := r.reservation.ListWaitlist(ctx, &reservationv1.ListWaitlistRequest{
		SessionId: sessionID, CustomerId: customerID,
	})
	if err != nil {
		return nil, mutationError(err, "could not load the waitlist", "the waitlist is not available")
	}

	entries := make([]*model.WaitlistEntry, 0, len(response.GetEntries()))
	for _, record := range response.GetEntries() {
		entry, err := waitlistModel(record)
		if err != nil {
			return nil, err
		}

		entries = append(entries, entry)
	}

	return entries, nil
}

func waitlistModel(record *reservationv1.WaitlistEntry) (*model.WaitlistEntry, error) {
	var state model.WaitlistState
	switch record.GetState() {
	case reservationv1.WaitlistState_WAITLIST_STATE_WAITING:
		state = model.WaitlistStateWaiting
	case reservationv1.WaitlistState_WAITLIST_STATE_OFFERED:
		state = model.WaitlistStateOffered
	case reservationv1.WaitlistState_WAITLIST_STATE_WITHDRAWN:
		state = model.WaitlistStateWithdrawn
	case reservationv1.WaitlistState_WAITLIST_STATE_CLOSED:
		state = model.WaitlistStateClosed
	default:
		return nil, errors.New("waitlist entry contains an unsupported state")
	}

	entry := &model.WaitlistEntry{ID: record.GetId(), SeatID: record.GetSeatId(), State: state}
	if state == model.WaitlistStateWaiting && record.GetPosition() > 0 {
		position := int(record.GetPosition())
		entry.Position = &position
	}

	return entry, nil
}
