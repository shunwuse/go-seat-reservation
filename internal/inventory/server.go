package inventory

import (
	"context"
	"slices"
	"strings"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Server manages one session's seat inventory in memory.
type Server struct {
	inventoryv1.UnimplementedSeatInventoryServiceServer

	sessionID string
	seatIDs   []string
}

func NewServer(sessionID string, seatIDs []string) *Server {
	ids := slices.Clone(seatIDs)
	slices.Sort(ids)
	ids = slices.Compact(ids)

	return &Server{
		sessionID: sessionID,
		seatIDs:   ids,
	}
}

func (s *Server) ListSeats(_ context.Context, req *inventoryv1.ListSeatsRequest) (*inventoryv1.ListSeatsResponse, error) {
	if err := s.checkSession(req.GetSessionId()); err != nil {
		return nil, err
	}

	seats := make([]*inventoryv1.Seat, 0, len(s.seatIDs))
	for _, id := range s.seatIDs {
		seats = append(seats, &inventoryv1.Seat{SeatId: id, State: inventoryv1.SeatState_SEAT_STATE_AVAILABLE})
	}

	return &inventoryv1.ListSeatsResponse{Seats: seats}, nil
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
