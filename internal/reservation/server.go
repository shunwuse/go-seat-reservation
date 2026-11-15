package reservation

import (
	"context"
	"crypto/rand"
	"strings"
	"sync"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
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

	mu           sync.Mutex
	reservations map[string]reservationRecord
}

type reservationRecord struct {
	id         string
	customerID string
	sessionID  string
	seatID     string
	holdID     string
	expiresAt  time.Time
	confirmed  bool
}

func NewServer(inventory inventoryv1.SeatInventoryServiceClient) *Server {
	return &Server{
		inventory:    inventory,
		reservations: make(map[string]reservationRecord),
	}
}

func (s *Server) CreateReservation(ctx context.Context, req *reservationv1.CreateReservationRequest) (*reservationv1.CreateReservationResponse, error) {
	customerID := req.GetCustomerId()
	if strings.TrimSpace(customerID) == "" {
		return nil, status.Error(codes.InvalidArgument, "customer_id is required")
	}

	id := rand.Text()
	hold, err := s.holdSeat(ctx, &inventoryv1.HoldSeatRequest{
		SessionId:   req.GetSessionId(),
		SeatId:      req.GetSeatId(),
		OperationId: id,
	})
	if err != nil {
		return nil, err
	}

	record := reservationRecord{
		id:         id,
		customerID: customerID,
		sessionID:  req.GetSessionId(),
		seatID:     req.GetSeatId(),
		holdID:     hold.GetHoldId(),
		expiresAt:  hold.GetExpiresAt().AsTime(),
	}

	s.mu.Lock()
	s.reservations[id] = record
	s.mu.Unlock()

	return &reservationv1.CreateReservationResponse{Reservation: record.response()}, nil
}

func (s *Server) holdSeat(ctx context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
	var lastErr error
	for range maxHoldAttempts {
		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}

		attemptCtx, cancel := context.WithTimeout(ctx, holdAttemptTimeout)
		hold, err := s.inventory.HoldSeat(attemptCtx, req)
		cancel()

		switch status.Code(err) {
		case codes.Unavailable, codes.DeadlineExceeded:
			lastErr = err
		default:
			return hold, err
		}
	}

	return nil, lastErr
}

func (s *Server) GetReservation(_ context.Context, req *reservationv1.GetReservationRequest) (*reservationv1.GetReservationResponse, error) {
	record, err := s.lookup(req.GetReservationId(), req.GetCustomerId())
	if err != nil {
		return nil, err
	}

	return &reservationv1.GetReservationResponse{Reservation: record.response()}, nil
}

func (s *Server) ConfirmReservation(ctx context.Context, req *reservationv1.ConfirmReservationRequest) (*reservationv1.ConfirmReservationResponse, error) {
	record, err := s.lookup(req.GetReservationId(), req.GetCustomerId())
	if err != nil {
		return nil, err
	}
	if record.confirmed {
		return &reservationv1.ConfirmReservationResponse{Reservation: record.response()}, nil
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

	s.mu.Lock()
	s.reservations[record.id] = record
	s.mu.Unlock()

	return &reservationv1.ConfirmReservationResponse{Reservation: record.response()}, nil
}

func (s *Server) lookup(id, customerID string) (reservationRecord, error) {
	if strings.TrimSpace(id) == "" || strings.TrimSpace(customerID) == "" {
		return reservationRecord{}, status.Error(codes.InvalidArgument, "reservation_id and customer_id are required")
	}

	s.mu.Lock()
	record, ok := s.reservations[id]
	s.mu.Unlock()

	if !ok || record.customerID != customerID {
		return reservationRecord{}, status.Error(codes.NotFound, "reservation not found")
	}

	return record, nil
}

func (r reservationRecord) response() *reservationv1.Reservation {
	state := reservationv1.ReservationState_RESERVATION_STATE_HELD
	if r.confirmed {
		state = reservationv1.ReservationState_RESERVATION_STATE_CONFIRMED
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
