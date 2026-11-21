package reservation

import (
	"context"
	"log/slog"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const waitlistRetry = 250 * time.Millisecond

// RunWaitlist checks durable state on startup and while there are waiters. It
// doesn't depend on Inventory's invalidation stream to advance the queue.
func (s *Server) RunWaitlist(ctx context.Context) {
	changed, unsubscribe := s.waitlistWake.Subscribe()
	defer unsubscribe()

	failed := false
	for ctx.Err() == nil {
		pending, err := s.promoteWaitlists(ctx)
		if err != nil && !failed && ctx.Err() == nil {
			slog.WarnContext(ctx, "waitlist worker will retry", "status", status.Code(err).String())
		}
		failed = err != nil

		waitForWaitlist(ctx, changed, pending || failed)
	}
}

func waitForWaitlist(ctx context.Context, changed <-chan struct{}, retry bool) {
	var timeout <-chan time.Time
	if retry {
		timer := time.NewTimer(waitlistRetry)
		defer timer.Stop()
		timeout = timer.C
	}

	select {
	case <-ctx.Done():
	case <-changed:
	case <-timeout:
	}
}

func (s *Server) promoteWaitlists(ctx context.Context) (bool, error) {
	readCtx, cancel := context.WithTimeout(ctx, time.Second)
	heads, err := s.store.queueHeads(readCtx)
	cancel()
	if err != nil || len(heads) == 0 {
		return false, err
	}

	// One bounded attempt per active seat. A busy seat doesn't stop another
	// queue head from being offered, and seats without a queue are not polled.
	results := make(chan error, len(heads))
	for _, head := range heads {
		go func(seat seatKey) {
			stepCtx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()

			results <- s.offerNext(stepCtx, seat)
		}(head.seat())
	}

	var firstErr error
	for range heads {
		if err := <-results; err != nil && firstErr == nil {
			firstErr = err
		}
	}

	return true, firstErr
}

func (s *Server) offerNext(ctx context.Context, seat seatKey) error {
	ctx, unlock, err := s.guardSeat(ctx, seat, true)
	if err != nil || unlock == nil {
		return err
	}
	defer unlock()

	entry, err := s.store.queueHead(ctx, seat)
	if err != nil || entry.id == "" {
		return err
	}

	hold, err := s.inventory.OfferWaitlistHold(ctx, &inventoryv1.OfferWaitlistHoldRequest{
		SessionId: entry.sessionID, SeatId: entry.seatID, OperationId: entry.id,
	})
	switch status.Code(err) {
	case codes.FailedPrecondition:
		return nil // Still held; retry without changing queue order.
	case codes.AlreadyExists:
		if err := s.store.closeWaitlist(ctx, seat); err != nil {
			return err
		}
	case codes.Aborted:
		// A withdrawal committed at Inventory before the local write completed.
		if err := s.store.withdrawWaiter(ctx, entry.id); err != nil {
			return err
		}
	case codes.OK:
		if err := s.finishOffer(ctx, entry, hold); err != nil {
			return err
		}
	default:
		return err
	}

	s.reservationHub(seat.sessionID).Notify()

	return nil
}

func (s *Server) finishOffer(ctx context.Context, entry waitlistEntry, hold *inventoryv1.OfferWaitlistHoldResponse) error {
	if hold.GetHoldId() == "" || !hold.GetExpiresAt().IsValid() {
		return status.Error(codes.Internal, "inventory returned an invalid offer")
	}

	// The durable queue ID is also the downstream operation and reservation ID.
	// Finishing the offer atomically makes a replay safe after a process crash.
	if err := s.store.finishWaitlistOffer(ctx, reservationRecord{
		id: entry.id, customerID: entry.customerID, sessionID: entry.sessionID, seatID: entry.seatID,
		holdID: hold.GetHoldId(), expiresAt: hold.GetExpiresAt().AsTime(),
	}); err != nil {
		return err
	}

	return nil
}
