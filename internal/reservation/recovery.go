package reservation

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	recoveryInterval = time.Second
	recoveryTimeout  = 500 * time.Millisecond
)

// RunHoldRecovery scans immediately and retries transient failures without
// delaying startup. Each pass is sequential; a failing seat gets one bounded
// attempt per pass and cannot prevent attempts for the remaining seats.
func (s *Server) RunHoldRecovery(ctx context.Context) {
	failed := false
	for ctx.Err() == nil {
		err := s.RecoverPendingHolds(ctx)
		if err != nil && !failed && ctx.Err() == nil {
			slog.WarnContext(ctx, "hold recovery will retry", "error", err)
		}
		failed = err != nil

		timer := time.NewTimer(recoveryInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}

// RecoverPendingHolds makes one pass over durable intents. It can run while
// serving: foreground Hold and recovery serialize on the same seat.
func (s *Server) RecoverPendingHolds(ctx context.Context) error {
	readCtx, cancel := context.WithTimeout(ctx, recoveryTimeout)
	intents, err := s.store.listHoldIntents(readCtx)
	cancel()
	if err != nil {
		return err
	}

	var failures []error
	for _, intent := range intents {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(failures, err)...)
		}
		attemptCtx, cancel := context.WithTimeout(ctx, recoveryTimeout)
		err := s.recoverPendingHold(attemptCtx, intent)
		cancel()
		if err != nil {
			failures = append(failures, fmt.Errorf("recover hold %q: %w", intent.id, err))
		}
	}

	return errors.Join(failures...)
}

func (s *Server) recoverPendingHold(ctx context.Context, intent holdIntent) error {
	ctx, unlock, err := s.guardSeat(ctx, seatKey{sessionID: intent.sessionID, seatID: intent.seatID}, true)
	if err != nil || unlock == nil {
		return err
	}
	defer unlock()

	// A foreground request may finish while this recovery waits for the seat.
	pending, err := s.store.hasHoldIntent(ctx, intent.id)
	if err != nil || !pending {
		return err
	}

	return s.recoverHold(ctx, intent)
}

// recoverHold runs under the seat lock, also when called by waitlist enrollment.
func (s *Server) recoverHold(ctx context.Context, intent holdIntent) error {
	result, err := s.inventory.ResolveHoldOutcome(ctx, &inventoryv1.ResolveHoldOutcomeRequest{
		SessionId: intent.sessionID, SeatId: intent.seatID, OperationId: intent.id,
	})
	if isHoldRejection(err) {
		return s.store.discardHoldIntent(ctx, intent.id)
	}
	if err != nil {
		return err
	}

	hold := result.GetHold()
	if hold == nil {
		return s.store.discardHoldIntent(ctx, intent.id)
	}
	if hold.GetHoldId() == "" || !hold.GetExpiresAt().IsValid() {
		return status.Error(codes.Internal, "inventory returned an invalid hold outcome")
	}
	expiresAt := hold.GetExpiresAt().AsTime()
	if !time.Now().Before(expiresAt) {
		return s.store.discardHoldIntent(ctx, intent.id)
	}

	if err := s.store.finishHold(ctx, reservationRecord{
		id: intent.id, customerID: intent.customerID, sessionID: intent.sessionID, seatID: intent.seatID,
		holdID: hold.GetHoldId(), expiresAt: expiresAt,
	}); err != nil {
		return err
	}

	s.reservationHub(intent.sessionID).Notify()

	return nil
}
