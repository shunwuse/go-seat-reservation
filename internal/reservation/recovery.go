package reservation

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// RecoverPendingHolds makes one pass over intents left by an earlier run.
// Call it before serving new reservation requests.
func (s *Server) RecoverPendingHolds(ctx context.Context) error {
	intents, err := s.store.listHoldIntents(ctx)
	if err != nil {
		return err
	}

	var failures []error
	for _, intent := range intents {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(failures, err)...)
		}
		if err := s.recoverHold(ctx, intent); err != nil {
			failures = append(failures, fmt.Errorf("recover hold %q: %w", intent.id, err))
		}
	}

	return errors.Join(failures...)
}

func (s *Server) recoverHold(ctx context.Context, intent holdIntent) error {
	record, err := s.resolveHoldIntent(ctx, intent)
	if isHoldRejection(err) {
		// Inventory definitively rejected the hold and the intent was removed.
		return nil
	}
	if err != nil {
		return err
	}

	// A replay can return an old successful outcome even after the hold expired.
	if !time.Now().Before(record.expiresAt) {
		return s.store.discardHoldIntent(ctx, intent.id)
	}

	return s.store.finishHold(ctx, record)
}
