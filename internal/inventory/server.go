package inventory

import (
	"context"
	"crypto/rand"
	"slices"
	"strings"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"example.com/seat-reservation/internal/invalidation"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const holdTTL = 30 * time.Second

// Server manages the seat inventory of one session.
type Server struct {
	inventoryv1.UnimplementedSeatInventoryServiceServer

	sessionID string
	seatIDs   []string
	now       func() time.Time
	store     seatStore
	changes   invalidation.Hub
}

func NewServer(sessionID string, seatIDs []string) *Server {
	return NewServerWithClock(sessionID, seatIDs, time.Now)
}

// NewServerWithClock lets expiry be tested without waiting for wall-clock time.
func NewServerWithClock(sessionID string, seatIDs []string, now func() time.Time) *Server {
	return newServer(sessionID, seatIDs, now, newMemoryStore())
}

func newServer(sessionID string, seatIDs []string, now func() time.Time, store seatStore) *Server {
	ids := slices.Clone(seatIDs)
	slices.Sort(ids)
	ids = slices.Compact(ids)

	return &Server{sessionID: sessionID, seatIDs: ids, now: now, store: store}
}

func (s *Server) ListSeats(ctx context.Context, req *inventoryv1.ListSeatsRequest) (*inventoryv1.ListSeatsResponse, error) {
	if err := s.checkSession(req.GetSessionId()); err != nil {
		return nil, err
	}

	seats := make([]*inventoryv1.Seat, 0, len(s.seatIDs))
	if err := s.store.view(ctx, func(holds map[string]seatHold) {
		now := s.now()
		for _, id := range s.seatIDs {
			state := inventoryv1.SeatState_SEAT_STATE_AVAILABLE
			if hold := holds[id]; hold.active(now) {
				state = inventoryv1.SeatState_SEAT_STATE_HELD
				if hold.booked {
					state = inventoryv1.SeatState_SEAT_STATE_BOOKED
				}
			}
			seats = append(seats, &inventoryv1.Seat{SeatId: id, State: state})
		}
	}); err != nil {
		return nil, err
	}

	return &inventoryv1.ListSeatsResponse{Seats: seats}, nil
}

func (s *Server) HoldSeat(ctx context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
	return s.hold(ctx, req, false)
}

func (s *Server) hold(ctx context.Context, req *inventoryv1.HoldSeatRequest, offer bool) (*inventoryv1.HoldSeatResponse, error) {
	if err := s.checkSession(req.GetSessionId()); err != nil {
		return nil, err
	}
	id := req.GetSeatId()
	if err := s.checkSeat(id); err != nil {
		return nil, err
	}

	operationID := req.GetOperationId()
	if offer && operationID == "" {
		return nil, status.Error(codes.InvalidArgument, "operation_id is required for an offer")
	}
	if operationID != "" && strings.TrimSpace(operationID) == "" {
		return nil, status.Error(codes.InvalidArgument, "operation_id cannot be blank")
	}

	result := holdResult{seatID: id}
	changed := false
	err := s.store.update(ctx, func(tx seatTx) error {
		if operationID != "" {
			previous, exists, err := tx.getOperation(operationID)
			if err != nil {
				return err
			}
			if exists {
				if previous.seatID != id {
					return status.Error(codes.InvalidArgument, "operation_id was already used for another seat")
				}
				if offer {
					if previous.hold.id == "" {
						return status.Error(codes.Aborted, "the waitlist offer was withdrawn")
					}

					released, err := tx.wasReleased(id, previous.hold.id)
					if err != nil {
						return err
					}
					if released {
						return status.Error(codes.Aborted, "the waitlist offer was withdrawn")
					}
				}
				result = previous

				return nil
			}
		}

		current, err := tx.getHold(id)
		if err != nil {
			return err
		}
		now := s.now()
		if offer {
			switch {
			case current.booked:
				return status.Error(codes.AlreadyExists, "the seat is booked")
			case current.active(now):
				// Don't persist a rejection while the queue head is waiting.
				return status.Error(codes.FailedPrecondition, "the seat is still held")
			}
		}

		if !current.active(now) {
			result.hold = seatHold{id: rand.Text(), expiresAt: now.Add(holdTTL)}
			if err := tx.saveHold(id, result.hold); err != nil {
				return err
			}
			changed = true
		}
		if operationID != "" {
			return tx.saveOperation(operationID, result)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	if changed {
		s.changes.Notify()
	}

	return result.response()
}

func (s *Server) ConfirmSeat(ctx context.Context, req *inventoryv1.ConfirmSeatRequest) (*inventoryv1.ConfirmSeatResponse, error) {
	if err := s.checkSession(req.GetSessionId()); err != nil {
		return nil, err
	}

	id := req.GetSeatId()
	if err := s.checkSeat(id); err != nil {
		return nil, err
	}

	holdID := req.GetHoldId()
	if strings.TrimSpace(holdID) == "" {
		return nil, status.Error(codes.InvalidArgument, "hold_id is required")
	}

	changed := false
	err := s.store.update(ctx, func(tx seatTx) error {
		hold, err := tx.getHold(id)
		if err != nil {
			return err
		}
		if !hold.active(s.now()) || hold.id != holdID {
			return status.Errorf(codes.FailedPrecondition, "hold is not valid for seat %q", id)
		}

		if hold.booked {
			return nil
		}

		hold.booked = true
		changed = true

		return tx.saveHold(id, hold)
	})
	if err != nil {
		return nil, err
	}

	if changed {
		s.changes.Notify()
	}

	return &inventoryv1.ConfirmSeatResponse{
		Seat: &inventoryv1.Seat{SeatId: id, State: inventoryv1.SeatState_SEAT_STATE_BOOKED},
	}, nil
}

func (r holdResult) response() (*inventoryv1.HoldSeatResponse, error) {
	if r.hold.id == "" {
		return nil, status.Errorf(codes.FailedPrecondition, "seat %q is not available", r.seatID)
	}

	return &inventoryv1.HoldSeatResponse{
		Seat: &inventoryv1.Seat{
			SeatId: r.seatID,
			State:  inventoryv1.SeatState_SEAT_STATE_HELD,
		},
		HoldId:    r.hold.id,
		ExpiresAt: timestamppb.New(r.hold.expiresAt),
	}, nil
}

func (s *Server) checkSeat(id string) error {
	if strings.TrimSpace(id) == "" {
		return status.Error(codes.InvalidArgument, "seat_id is required")
	}

	if _, found := slices.BinarySearch(s.seatIDs, id); !found {
		return status.Errorf(codes.NotFound, "seat %q not found", id)
	}

	return nil
}

func (s *Server) checkSession(id string) error {
	switch {
	case strings.TrimSpace(id) == "":
		return status.Error(codes.InvalidArgument, "session_id is required")
	case id != s.sessionID:
		return status.Errorf(codes.NotFound, "session %q not found", id)
	default:
		return nil
	}
}
