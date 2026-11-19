package inventory

import (
	"context"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
)

func (s *SessionServer) OfferWaitlistHold(ctx context.Context, req *inventoryv1.OfferWaitlistHoldRequest) (*inventoryv1.OfferWaitlistHoldResponse, error) {
	session, err := s.session(req.GetSessionId())
	if err != nil {
		return nil, err
	}

	return session.OfferWaitlistHold(ctx, req)
}

func (s *Server) OfferWaitlistHold(ctx context.Context, req *inventoryv1.OfferWaitlistHoldRequest) (*inventoryv1.OfferWaitlistHoldResponse, error) {
	hold, err := s.hold(ctx, &inventoryv1.HoldSeatRequest{
		SessionId:   req.GetSessionId(),
		SeatId:      req.GetSeatId(),
		OperationId: req.GetOperationId(),
	}, true)
	if err != nil {
		return nil, err
	}

	return &inventoryv1.OfferWaitlistHoldResponse{
		HoldId:    hold.GetHoldId(),
		ExpiresAt: hold.GetExpiresAt(),
	}, nil
}
