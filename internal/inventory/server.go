package inventory

import (
	"context"
	"crypto/rand"
	"slices"
	"strings"
	"sync"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const holdTTL = 30 * time.Second

// Server manages one session's seat inventory in memory.
type Server struct {
	inventoryv1.UnimplementedSeatInventoryServiceServer

	sessionID string
	seatIDs   []string
	now       func() time.Time

	mu             sync.Mutex
	holds          map[string]seatHold
	holdOperations map[string]holdResult
}

type seatHold struct {
	id        string
	expiresAt time.Time
}

type holdResult struct {
	seatID string
	hold   seatHold
}

func NewServer(sessionID string, seatIDs []string) *Server {
	return NewServerWithClock(sessionID, seatIDs, time.Now)
}

// NewServerWithClock lets expiry be tested without waiting for wall-clock time.
func NewServerWithClock(sessionID string, seatIDs []string, now func() time.Time) *Server {
	ids := slices.Clone(seatIDs)
	slices.Sort(ids)
	ids = slices.Compact(ids)

	return &Server{
		sessionID:      sessionID,
		seatIDs:        ids,
		now:            now,
		holds:          make(map[string]seatHold),
		holdOperations: make(map[string]holdResult),
	}
}

func (s *Server) ListSeats(_ context.Context, req *inventoryv1.ListSeatsRequest) (*inventoryv1.ListSeatsResponse, error) {
	if err := s.checkSession(req.GetSessionId()); err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	seats := make([]*inventoryv1.Seat, 0, len(s.seatIDs))
	for _, id := range s.seatIDs {
		state := inventoryv1.SeatState_SEAT_STATE_AVAILABLE
		if _, ok := s.currentHold(id, now); ok {
			state = inventoryv1.SeatState_SEAT_STATE_HELD
		}

		seats = append(seats, &inventoryv1.Seat{SeatId: id, State: state})
	}

	return &inventoryv1.ListSeatsResponse{Seats: seats}, nil
}

func (s *Server) HoldSeat(_ context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
	if err := s.checkSession(req.GetSessionId()); err != nil {
		return nil, err
	}
	id := req.GetSeatId()
	if err := s.checkSeat(id); err != nil {
		return nil, err
	}

	operationID := req.GetOperationId()
	if operationID != "" && strings.TrimSpace(operationID) == "" {
		return nil, status.Error(codes.InvalidArgument, "operation_id cannot be blank")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if result, ok := s.holdOperations[operationID]; ok {
		if result.seatID != id {
			return nil, status.Error(codes.InvalidArgument, "operation_id was already used for another seat")
		}

		return result.response()
	}

	result := holdResult{
		seatID: id,
	}

	now := s.now()
	if _, occupied := s.currentHold(id, now); !occupied {
		result.hold = seatHold{
			id:        rand.Text(),
			expiresAt: now.Add(holdTTL),
		}

		s.holds[id] = result.hold
	}
	if operationID != "" {
		s.holdOperations[operationID] = result
	}

	return result.response()
}

// currentHold requires mu to be held. A hold is expired at, not after, expiresAt.
func (s *Server) currentHold(seatID string, now time.Time) (seatHold, bool) {
	hold, ok := s.holds[seatID]
	if ok && !now.Before(hold.expiresAt) {
		delete(s.holds, seatID)
		return seatHold{}, false
	}

	return hold, ok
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
