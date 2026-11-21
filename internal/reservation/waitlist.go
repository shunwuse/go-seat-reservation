package reservation

import (
	"context"
	"crypto/rand"
	"strings"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The booking path and the waitlist worker share an admission lock per seat.
func (s *Server) checkDirectHold(ctx context.Context, seat seatKey) error {
	head, err := s.store.queueHead(ctx, seat)
	if err != nil {
		return err
	}
	if head.id != "" {
		return status.Error(codes.FailedPrecondition, "the seat has a waitlist")
	}

	return nil
}

func (s *Server) JoinWaitlist(ctx context.Context, req *reservationv1.JoinWaitlistRequest) (*reservationv1.JoinWaitlistResponse, error) {
	customerID, sessionID, seatID := req.GetCustomerId(), req.GetSessionId(), req.GetSeatId()
	if strings.TrimSpace(customerID) == "" {
		return nil, status.Error(codes.InvalidArgument, "customer_id is required")
	}
	if strings.TrimSpace(sessionID) == "" || strings.TrimSpace(seatID) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id and seat_id are required")
	}

	ctx, unlock, err := s.guardSeat(ctx, seatKey{sessionID: sessionID, seatID: seatID}, false)
	if err != nil {
		return nil, err
	}
	defer unlock()

	entries, err := s.store.customerWaitlist(ctx, sessionID, customerID)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if entry.seatID == seatID && entry.state == waiting {
			return &reservationv1.JoinWaitlistResponse{Entry: entry.response()}, nil
		}
	}

	if err := s.checkEnrollment(ctx, sessionID, seatID, customerID); err != nil {
		return nil, err
	}

	entry := waitlistEntry{id: rand.Text(), customerID: customerID, sessionID: sessionID, seatID: seatID, state: waiting}
	// A database commit can succeed even when the caller loses the response.
	// Wake the worker before unlocking in either case so it checks durable state.
	defer s.waitlistWake.Notify()
	defer s.reservationHub(sessionID).Notify()

	entry.position, err = s.store.addWaiter(ctx, entry)
	if err != nil {
		return nil, err
	}

	return &reservationv1.JoinWaitlistResponse{Entry: entry.response()}, nil
}

func (s *Server) checkEnrollment(ctx context.Context, sessionID, seatID, customerID string) error {
	// Resolve earlier direct holds under the seat lock before admitting a waiter.
	// A delayed Hold must not allocate a seat ahead of the newly admitted queue.
	intents, err := s.store.listHoldIntents(ctx)
	if err != nil {
		return err
	}
	for _, intent := range intents {
		if intent.sessionID == sessionID && intent.seatID == seatID {
			if err := s.recoverHold(ctx, intent); err != nil {
				return err
			}
		}
	}

	records, err := s.store.list(ctx, sessionID, customerID)
	if err != nil {
		return err
	}
	now := time.Now()
	for _, record := range records {
		if record.seatID == seatID && !record.released && !record.confirmed && now.Before(record.expiresAt) {
			return status.Error(codes.FailedPrecondition, "you already hold this seat")
		}
	}

	response, err := s.inventory.ListSeats(ctx, &inventoryv1.ListSeatsRequest{SessionId: sessionID})
	if err != nil {
		return err
	}
	for _, seat := range response.GetSeats() {
		if seat.GetSeatId() != seatID {
			continue
		}
		if seat.GetState() != inventoryv1.SeatState_SEAT_STATE_HELD {
			return status.Error(codes.FailedPrecondition, "only held seats can be joined")
		}

		return nil
	}

	return status.Error(codes.NotFound, "seat not found")
}

func (s *Server) LeaveWaitlist(ctx context.Context, req *reservationv1.LeaveWaitlistRequest) (*reservationv1.LeaveWaitlistResponse, error) {
	id, customerID := req.GetId(), req.GetCustomerId()
	if strings.TrimSpace(id) == "" || strings.TrimSpace(customerID) == "" {
		return nil, status.Error(codes.InvalidArgument, "id and customer_id are required")
	}

	entry, err := s.store.getWaiter(ctx, id, customerID)
	if err != nil {
		return nil, err
	}
	if entry.id == "" {
		return nil, status.Error(codes.NotFound, "waitlist entry not found")
	}

	ctx, unlock, err := s.guardSeat(ctx, entry.seat(), false)
	if err != nil {
		return nil, err
	}
	defer unlock()

	entry, err = s.store.getWaiter(ctx, id, customerID)
	if err != nil {
		return nil, err
	}
	switch entry.state {
	case withdrawn:
		return &reservationv1.LeaveWaitlistResponse{Entry: entry.response()}, nil
	case waiting:
		if err := s.withdrawWaitlistEntry(ctx, entry); err != nil {
			return nil, err
		}
		entry.state = withdrawn

		return &reservationv1.LeaveWaitlistResponse{Entry: entry.response()}, nil
	default:
		return nil, status.Error(codes.FailedPrecondition, "the entry is no longer waiting")
	}
}

func (s *Server) withdrawWaitlistEntry(ctx context.Context, entry waitlistEntry) error {
	_, err := s.inventory.WithdrawWaitlistOffer(ctx, &inventoryv1.WithdrawWaitlistOfferRequest{
		SessionId: entry.sessionID, SeatId: entry.seatID, OperationId: entry.id,
	})
	if err != nil {
		return err
	}
	if err := s.store.withdrawWaiter(ctx, entry.id); err != nil {
		return err
	}

	s.reservationHub(entry.sessionID).Notify()
	s.waitlistWake.Notify()

	return nil
}

func (s *Server) ListWaitlist(ctx context.Context, req *reservationv1.ListWaitlistRequest) (*reservationv1.ListWaitlistResponse, error) {
	sessionID, customerID := req.GetSessionId(), req.GetCustomerId()
	if strings.TrimSpace(sessionID) == "" || strings.TrimSpace(customerID) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id and customer_id are required")
	}
	entries, err := s.store.customerWaitlist(ctx, sessionID, customerID)
	if err != nil {
		return nil, err
	}

	response := &reservationv1.ListWaitlistResponse{}
	for _, entry := range entries {
		response.Entries = append(response.Entries, entry.response())
	}

	return response, nil
}

func (entry waitlistEntry) response() *reservationv1.WaitlistEntry {
	var state reservationv1.WaitlistState
	switch entry.state {
	case waiting:
		state = reservationv1.WaitlistState_WAITLIST_STATE_WAITING
	case offered:
		state = reservationv1.WaitlistState_WAITLIST_STATE_OFFERED
	case withdrawn:
		state = reservationv1.WaitlistState_WAITLIST_STATE_WITHDRAWN
	case closed:
		state = reservationv1.WaitlistState_WAITLIST_STATE_CLOSED
	}

	result := &reservationv1.WaitlistEntry{Id: entry.id, SeatId: entry.seatID, State: state}
	if entry.state == waiting && entry.position > 0 {
		result.Position = &entry.position
	}

	return result
}
