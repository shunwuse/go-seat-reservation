package inventory

import (
	"context"
	"slices"
	"strings"
	"sync"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Server manages one session's seat inventory in memory.
type Server struct {
	inventoryv1.UnimplementedSeatInventoryServiceServer

	sessionID string
	seatIDs   []string

	mu   sync.Mutex
	held map[string]bool
}

func NewServer(sessionID string, seatIDs []string) *Server {
	ids := slices.Clone(seatIDs)
	slices.Sort(ids)
	ids = slices.Compact(ids)

	return &Server{
		sessionID: sessionID,
		seatIDs:   ids,
		held:      make(map[string]bool),
	}
}

func (s *Server) ListSeats(_ context.Context, req *inventoryv1.ListSeatsRequest) (*inventoryv1.ListSeatsResponse, error) {
	if err := s.checkSession(req.GetSessionId()); err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	seats := make([]*inventoryv1.Seat, 0, len(s.seatIDs))
	for _, id := range s.seatIDs {
		state := inventoryv1.SeatState_SEAT_STATE_AVAILABLE
		if s.held[id] {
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

	if strings.TrimSpace(id) == "" {
		return nil, status.Error(codes.InvalidArgument, "seat_id is required")
	}

	if _, found := slices.BinarySearch(s.seatIDs, id); !found {
		return nil, status.Errorf(codes.NotFound, "seat %q not found", id)
	}

	// Check and update under the same lock so two requests cannot both win.
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.held[id] {
		return nil, status.Errorf(codes.FailedPrecondition, "seat %q is already held", id)
	}
	s.held[id] = true

	return &inventoryv1.HoldSeatResponse{
		Seat: &inventoryv1.Seat{
			SeatId: id,
			State:  inventoryv1.SeatState_SEAT_STATE_HELD,
		},
	}, nil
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
