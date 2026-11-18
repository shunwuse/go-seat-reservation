package inventory

import (
	"context"
	"strings"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Server) ReleaseHold(ctx context.Context, req *inventoryv1.ReleaseHoldRequest) (*inventoryv1.ReleaseHoldResponse, error) {
	if err := s.checkSession(req.GetSessionId()); err != nil {
		return nil, err
	}

	seatID := req.GetSeatId()
	if err := s.checkSeat(seatID); err != nil {
		return nil, err
	}

	holdID := req.GetHoldId()
	if strings.TrimSpace(holdID) == "" {
		return nil, status.Error(codes.InvalidArgument, "hold_id is required")
	}

	changed := false
	err := s.store.update(ctx, func(tx seatTx) error {
		// A committed release can be retried even after someone else holds the seat.
		released, err := tx.wasReleased(seatID, holdID)
		if err != nil {
			return err
		}
		if released {
			return nil
		}

		hold, err := tx.getHold(seatID)
		if err != nil {
			return err
		}
		if hold.id != holdID || hold.booked || !hold.active(s.now()) {
			return status.Errorf(codes.FailedPrecondition, "hold is not releasable for seat %q", seatID)
		}

		changed = true

		return tx.releaseHold(seatID, holdID)
	})
	if err != nil {
		return nil, err
	}

	if changed {
		s.changes.Notify()
	}

	return &inventoryv1.ReleaseHoldResponse{}, nil
}
