package inventory

import (
	"context"
	"time"
)

const expiryStoreTimeout = time.Second
const expiryRetryDelay = time.Second

// StartExpiryNotifications starts one expiry worker per configured session.
func (s *SessionServer) StartExpiryNotifications(ctx context.Context) {
	for _, session := range s.sessions {
		go session.runExpiryNotifications(ctx)
	}
}

func (s *Server) runExpiryNotifications(ctx context.Context) {
	changed, unsubscribe := s.changes.Subscribe()
	defer unsubscribe()

	// Retain the last expired hold per seat so unchanged rows aren't announced again.
	var announced map[string]string
	stale := false
	for ctx.Err() == nil {
		readCtx, cancel := context.WithTimeout(ctx, expiryStoreTimeout)
		snapshot, err := s.expirySnapshot(readCtx, announced)
		cancel()
		if err != nil {
			stale = true
			now := s.now()
			waitForExpiry(ctx, nil, now.Add(expiryRetryDelay), now)
			continue
		}

		announced = snapshot.expired
		if snapshot.newExpiry || stale {
			s.changes.Notify()
		}
		stale = false

		waitForExpiry(ctx, changed, snapshot.next, s.now())
	}
}

type expiryState struct {
	next      time.Time
	expired   map[string]string
	newExpiry bool
}

func (s *Server) expirySnapshot(ctx context.Context, announced map[string]string) (expiryState, error) {
	state := expiryState{expired: make(map[string]string)}
	err := s.store.view(ctx, func(holds map[string]seatHold) {
		now := s.now()
		for seatID, hold := range holds {
			if hold.id == "" || hold.booked {
				continue
			}

			if !now.Before(hold.expiresAt) {
				state.expired[seatID] = hold.id
				state.newExpiry = state.newExpiry || announced[seatID] != hold.id
				continue
			}

			if state.next.IsZero() || hold.expiresAt.Before(state.next) {
				state.next = hold.expiresAt
			}
		}
	})

	return state, err
}

func waitForExpiry(ctx context.Context, changed <-chan struct{}, deadline, now time.Time) {
	var timerC <-chan time.Time
	if !deadline.IsZero() {
		timer := time.NewTimer(deadline.Sub(now))
		defer timer.Stop()
		timerC = timer.C
	}

	select {
	case <-ctx.Done():
	case <-changed:
	case <-timerC:
	}
}
