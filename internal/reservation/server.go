package reservation

import (
	"context"
	"crypto/rand"
	"strings"
	"sync"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/invalidation"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	maxHoldAttempts    = 2
	holdAttemptTimeout = 500 * time.Millisecond
)

type Server struct {
	reservationv1.UnimplementedReservationServiceServer

	inventory inventoryv1.SeatInventoryServiceClient
	store     reservationStore

	seatGuards         seatLocks
	waitlistWake       invalidation.Hub
	reservationChanges sync.Map // session ID to *invalidation.Hub
}

func NewServer(inventory inventoryv1.SeatInventoryServiceClient) *Server {
	return &Server{inventory: inventory, store: newMemoryStore()}
}

func (s *Server) CreateReservation(ctx context.Context, req *reservationv1.CreateReservationRequest) (*reservationv1.CreateReservationResponse, error) {
	customerID := req.GetCustomerId()
	if strings.TrimSpace(customerID) == "" {
		return nil, status.Error(codes.InvalidArgument, "customer_id is required")
	}

	seat := seatKey{sessionID: req.GetSessionId(), seatID: req.GetSeatId()}
	ctx, unlock, err := s.guardSeat(ctx, seat, false)
	if err != nil {
		return nil, err
	}
	defer unlock()

	if err := s.checkDirectHold(ctx, seat); err != nil {
		return nil, err
	}

	intent := holdIntent{
		id:         rand.Text(),
		customerID: customerID,
		sessionID:  req.GetSessionId(),
		seatID:     req.GetSeatId(),
	}
	if err := s.store.saveHoldIntent(ctx, intent); err != nil {
		return nil, err
	}

	record, err := s.resolveHoldIntent(ctx, intent)
	if err != nil {
		return nil, err
	}
	if err := s.store.finishHold(ctx, record); err != nil {
		return nil, err
	}

	return &reservationv1.CreateReservationResponse{Reservation: record.response()}, nil
}

func (s *Server) resolveHoldIntent(ctx context.Context, intent holdIntent) (reservationRecord, error) {
	hold, err := s.holdSeat(ctx, &inventoryv1.HoldSeatRequest{
		SessionId:   intent.sessionID,
		SeatId:      intent.seatID,
		OperationId: intent.id,
	})
	if err != nil {
		// An ambiguous failure leaves the original operation ID available for recovery.
		if isHoldRejection(err) {
			if discardErr := s.store.discardHoldIntent(ctx, intent.id); discardErr != nil {
				return reservationRecord{}, discardErr
			}
		}

		return reservationRecord{}, err
	}

	return reservationRecord{
		id:         intent.id,
		customerID: intent.customerID,
		sessionID:  intent.sessionID,
		seatID:     intent.seatID,
		holdID:     hold.GetHoldId(),
		expiresAt:  hold.GetExpiresAt().AsTime(),
	}, nil
}

func isHoldRejection(err error) bool {
	switch status.Code(err) {
	case codes.InvalidArgument, codes.NotFound, codes.FailedPrecondition:
		return true
	default:
		return false
	}
}

func (s *Server) holdSeat(ctx context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
	var lastErr error
	for attempt := range maxHoldAttempts {
		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}

		attemptCtx, cancel := context.WithTimeout(ctx, holdAttemptTimeout)
		hold, err := s.inventory.HoldSeat(attemptCtx, req)
		cancel()

		switch status.Code(err) {
		case codes.Unavailable, codes.DeadlineExceeded:
			lastErr = err
			trace.SpanFromContext(ctx).AddEvent("inventory.hold.attempt_failed", trace.WithAttributes(
				attribute.Int("attempt.number", attempt+1),
				attribute.String("grpc.status", status.Code(err).String()),
			))
		default:
			return hold, err
		}
	}

	return nil, lastErr
}

func (s *Server) GetReservation(ctx context.Context, req *reservationv1.GetReservationRequest) (*reservationv1.GetReservationResponse, error) {
	record, err := s.lookup(ctx, req.GetReservationId(), req.GetCustomerId())
	if err != nil {
		return nil, err
	}

	return &reservationv1.GetReservationResponse{Reservation: record.response()}, nil
}

func (s *Server) ConfirmReservation(ctx context.Context, req *reservationv1.ConfirmReservationRequest) (*reservationv1.ConfirmReservationResponse, error) {
	record, err := s.lookup(ctx, req.GetReservationId(), req.GetCustomerId())
	if err != nil {
		return nil, err
	}
	if record.confirmed {
		return &reservationv1.ConfirmReservationResponse{Reservation: record.response()}, nil
	}
	if record.released {
		return nil, status.Error(codes.FailedPrecondition, "the hold has been released")
	}

	_, err = s.inventory.ConfirmSeat(ctx, &inventoryv1.ConfirmSeatRequest{
		SessionId: record.sessionID,
		SeatId:    record.seatID,
		HoldId:    record.holdID,
	})
	if err != nil {
		return nil, err
	}

	record.confirmed = true

	if err := s.store.save(ctx, record); err != nil {
		return nil, err
	}

	return &reservationv1.ConfirmReservationResponse{Reservation: record.response()}, nil
}

func (s *Server) ListReservations(ctx context.Context, req *reservationv1.ListReservationsRequest) (*reservationv1.ListReservationsResponse, error) {
	sessionID, customerID := req.GetSessionId(), req.GetCustomerId()
	if strings.TrimSpace(sessionID) == "" || strings.TrimSpace(customerID) == "" {
		return nil, status.Error(codes.InvalidArgument, "session_id and customer_id are required")
	}

	records, err := s.store.list(ctx, sessionID, customerID)
	if err != nil {
		return nil, err
	}

	reservations := make([]*reservationv1.Reservation, 0, len(records))
	for _, record := range records {
		reservations = append(reservations, record.response())
	}

	return &reservationv1.ListReservationsResponse{Reservations: reservations}, nil
}

func (s *Server) lookup(ctx context.Context, id, customerID string) (reservationRecord, error) {
	if strings.TrimSpace(id) == "" || strings.TrimSpace(customerID) == "" {
		return reservationRecord{}, status.Error(codes.InvalidArgument, "reservation_id and customer_id are required")
	}

	record, ok, err := s.store.get(ctx, id)
	if err != nil {
		return reservationRecord{}, err
	}

	if !ok || record.customerID != customerID {
		return reservationRecord{}, status.Error(codes.NotFound, "reservation not found")
	}

	return record, nil
}

func (r reservationRecord) response() *reservationv1.Reservation {
	state := reservationv1.ReservationState_RESERVATION_STATE_HELD
	switch {
	case r.confirmed:
		state = reservationv1.ReservationState_RESERVATION_STATE_CONFIRMED
	case r.released:
		state = reservationv1.ReservationState_RESERVATION_STATE_RELEASED
	}

	return &reservationv1.Reservation{
		ReservationId: r.id,
		SessionId:     r.sessionID,
		SeatId:        r.seatID,
		CustomerId:    r.customerID,
		State:         state,
		ExpiresAt:     timestamppb.New(r.expiresAt),
	}
}
