package reservation

import (
	"context"
	"sync"

	"google.golang.org/grpc/status"
)

type seatKey struct {
	sessionID string
	seatID    string
}

type seatLock struct {
	token chan struct{}
	users int
}

// Only in-flight requests retain a seat lock. Inventory still decides whether
// the seat can be held; this lock orders admission and promotion in Reservation.
type seatLocks struct {
	mu    sync.Mutex
	locks map[seatKey]*seatLock
}

func (l *seatLocks) acquire(ctx context.Context, seat seatKey) (func(), error) {
	l.mu.Lock()
	if l.locks == nil {
		l.locks = make(map[seatKey]*seatLock)
	}
	lock := l.locks[seat]
	if lock == nil {
		lock = &seatLock{token: make(chan struct{}, 1)}
		l.locks[seat] = lock
	}
	lock.users++
	l.mu.Unlock()

	drop := func() {
		l.mu.Lock()
		defer l.mu.Unlock()

		lock.users--
		if lock.users == 0 {
			delete(l.locks, seat)
		}
	}

	select {
	case lock.token <- struct{}{}:
		return func() {
			<-lock.token
			drop()
		}, nil
	case <-ctx.Done():
		drop()

		return nil, status.FromContextError(ctx.Err()).Err()
	}
}
