package reservation

import (
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/invalidation"
	"example.com/seat-reservation/internal/sessioncatalog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Server) reservationHub(sessionID string) *invalidation.Hub {
	if hub, exists := s.reservationChanges.Load(sessionID); exists {
		return hub.(*invalidation.Hub)
	}

	hub, _ := s.reservationChanges.LoadOrStore(sessionID, &invalidation.Hub{})

	return hub.(*invalidation.Hub)
}

func (s *Server) WatchWaitlistChanges(req *reservationv1.WatchWaitlistChangesRequest, stream grpc.ServerStreamingServer[reservationv1.WatchWaitlistChangesResponse]) error {
	if !sessioncatalog.Contains(req.GetSessionId()) {
		return status.Error(codes.NotFound, "session not found")
	}

	changed, unsubscribe := s.reservationHub(req.GetSessionId()).Subscribe()
	defer unsubscribe()

	if err := stream.Send(&reservationv1.WatchWaitlistChangesResponse{}); err != nil {
		return err
	}

	ctx := stream.Context()
	for {
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-changed:
			if err := stream.Send(&reservationv1.WatchWaitlistChangesResponse{}); err != nil {
				return err
			}
		}
	}
}
