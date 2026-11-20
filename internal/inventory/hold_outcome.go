package inventory

import (
	"context"
	"strings"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *SessionServer) ResolveHoldOutcome(ctx context.Context, req *inventoryv1.ResolveHoldOutcomeRequest) (*inventoryv1.ResolveHoldOutcomeResponse, error) {
	session, err := s.session(req.GetSessionId())
	if err != nil {
		return nil, err
	}

	return session.ResolveHoldOutcome(ctx, req)
}

func (s *Server) ResolveHoldOutcome(ctx context.Context, req *inventoryv1.ResolveHoldOutcomeRequest) (*inventoryv1.ResolveHoldOutcomeResponse, error) {
	if err := s.checkSession(req.GetSessionId()); err != nil {
		return nil, err
	}
	seatID, operationID := req.GetSeatId(), req.GetOperationId()
	if err := s.checkSeat(seatID); err != nil {
		return nil, err
	}
	if strings.TrimSpace(operationID) == "" {
		return nil, status.Error(codes.InvalidArgument, "operation_id is required")
	}

	var result holdResult
	err := s.store.update(ctx, func(tx seatTx) error {
		previous, exists, err := tx.getOperation(operationID)
		if err != nil {
			return err
		}
		if !exists {
			// The resolution and a late HoldSeat serialize on the same lock.
			// Whichever wins decides the durable outcome for this operation.
			return tx.saveOperation(operationID, holdResult{seatID: seatID})
		}
		if previous.seatID != seatID {
			return status.Error(codes.InvalidArgument, "operation_id was already used for another seat")
		}
		result = previous

		return nil
	})
	if err != nil {
		return nil, err
	}
	if result.hold.id == "" {
		return &inventoryv1.ResolveHoldOutcomeResponse{}, nil
	}

	hold, err := result.response()
	if err != nil {
		return nil, err
	}

	return &inventoryv1.ResolveHoldOutcomeResponse{Hold: hold}, nil
}
