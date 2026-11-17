package reservation

import (
	"context"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Server) ReleaseReservationHold(ctx context.Context, req *reservationv1.ReleaseReservationHoldRequest) (*reservationv1.ReleaseReservationHoldResponse, error) {
	record, err := s.lookup(ctx, req.GetReservationId(), req.GetCustomerId())
	if err != nil {
		return nil, err
	}
	if record.confirmed {
		return nil, status.Error(codes.FailedPrecondition, "the reservation is already confirmed")
	}
	if record.released {
		return &reservationv1.ReleaseReservationHoldResponse{Reservation: record.response()}, nil
	}

	// Inventory decides whether the hold is still active. If saving below fails,
	// a repeated request can finish the release using the original hold ID.
	_, err = s.inventory.ReleaseHold(ctx, &inventoryv1.ReleaseHoldRequest{
		SessionId: record.sessionID,
		SeatId:    record.seatID,
		HoldId:    record.holdID,
	})
	if err != nil {
		return nil, err
	}

	record.released = true
	if err := s.store.save(ctx, record); err != nil {
		return nil, err
	}

	return &reservationv1.ReleaseReservationHoldResponse{Reservation: record.response()}, nil
}
