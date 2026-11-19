package inventory

import (
	"context"
	"strings"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *SessionServer) WithdrawWaitlistOffer(ctx context.Context, req *inventoryv1.WithdrawWaitlistOfferRequest) (*inventoryv1.WithdrawWaitlistOfferResponse, error) {
	session, err := s.session(req.GetSessionId())
	if err != nil {
		return nil, err
	}

	return session.WithdrawWaitlistOffer(ctx, req)
}

func (s *Server) WithdrawWaitlistOffer(ctx context.Context, req *inventoryv1.WithdrawWaitlistOfferRequest) (*inventoryv1.WithdrawWaitlistOfferResponse, error) {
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

	changed := false
	err := s.store.update(ctx, func(tx seatTx) error {
		offer, exists, err := tx.getOperation(operationID)
		if err != nil {
			return err
		}
		if !exists {
			// A delayed offer using this ID must not allocate the seat.
			return tx.saveOperation(operationID, holdResult{seatID: seatID})
		}
		if offer.seatID != seatID {
			return status.Error(codes.InvalidArgument, "operation_id was already used for another seat")
		}
		if offer.hold.id == "" {
			return nil
		}

		released, err := tx.wasReleased(seatID, offer.hold.id)
		if err != nil || released {
			return err
		}
		current, err := tx.getHold(seatID)
		if err != nil {
			return err
		}
		if current.id != offer.hold.id {
			// Remember the withdrawal without touching a replacement hold.
			return tx.rememberRelease(seatID, offer.hold.id)
		}
		if current.booked {
			return status.Error(codes.FailedPrecondition, "the seat is already booked")
		}

		changed = true

		return tx.releaseHold(seatID, offer.hold.id)
	})
	if err != nil {
		return nil, err
	}

	if changed {
		s.changes.Notify()
	}

	return &inventoryv1.WithdrawWaitlistOfferResponse{}, nil
}
