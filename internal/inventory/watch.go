package inventory

import (
	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

func (s *SessionServer) WatchSeatChanges(req *inventoryv1.WatchSeatChangesRequest, stream grpc.ServerStreamingServer[inventoryv1.WatchSeatChangesResponse]) error {
	session, err := s.session(req.GetSessionId())
	if err != nil {
		return err
	}

	return session.WatchSeatChanges(req, stream)
}

func (s *Server) WatchSeatChanges(req *inventoryv1.WatchSeatChangesRequest, stream grpc.ServerStreamingServer[inventoryv1.WatchSeatChangesResponse]) error {
	if err := s.checkSession(req.GetSessionId()); err != nil {
		return err
	}

	changes, unsubscribe := s.changes.Subscribe()
	defer unsubscribe()

	// Register before sending the initial invalidation so concurrent updates aren't lost.
	if err := stream.Send(&inventoryv1.WatchSeatChangesResponse{}); err != nil {
		return err
	}

	ctx := stream.Context()
	for {
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-changes:
			if err := stream.Send(&inventoryv1.WatchSeatChangesResponse{}); err != nil {
				return err
			}
		}
	}
}
