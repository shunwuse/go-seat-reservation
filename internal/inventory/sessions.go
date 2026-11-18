package inventory

import (
	"context"
	"strings"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// SessionServer routes each request to its session's inventory and store.
type SessionServer struct {
	inventoryv1.UnimplementedSeatInventoryServiceServer

	sessions map[string]*Server
}

func NewSessionServer(sessions ...*Server) *SessionServer {
	byID := make(map[string]*Server, len(sessions))
	for _, session := range sessions {
		byID[session.sessionID] = session
	}

	return &SessionServer{sessions: byID}
}

func (s *SessionServer) ListSeats(ctx context.Context, req *inventoryv1.ListSeatsRequest) (*inventoryv1.ListSeatsResponse, error) {
	session, err := s.session(req.GetSessionId())
	if err != nil {
		return nil, err
	}

	return session.ListSeats(ctx, req)
}

func (s *SessionServer) HoldSeat(ctx context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
	session, err := s.session(req.GetSessionId())
	if err != nil {
		return nil, err
	}

	return session.HoldSeat(ctx, req)
}

func (s *SessionServer) ConfirmSeat(ctx context.Context, req *inventoryv1.ConfirmSeatRequest) (*inventoryv1.ConfirmSeatResponse, error) {
	session, err := s.session(req.GetSessionId())
	if err != nil {
		return nil, err
	}

	return session.ConfirmSeat(ctx, req)
}

func (s *SessionServer) ReleaseHold(ctx context.Context, req *inventoryv1.ReleaseHoldRequest) (*inventoryv1.ReleaseHoldResponse, error) {
	session, err := s.session(req.GetSessionId())
	if err != nil {
		return nil, err
	}

	return session.ReleaseHold(ctx, req)
}

func (s *SessionServer) session(id string) (*Server, error) {
	if strings.TrimSpace(id) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id is required")
	}

	session, ok := s.sessions[id]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "session %q not found", id)
	}

	return session, nil
}
