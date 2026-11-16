package reservation

import (
	"context"
	"sync"
	"time"
)

type reservationRecord struct {
	id         string
	customerID string
	sessionID  string
	seatID     string
	holdID     string
	expiresAt  time.Time
	confirmed  bool
}

type reservationStore interface {
	save(ctx context.Context, record reservationRecord) error
	get(ctx context.Context, id string) (reservationRecord, bool, error)
}

type memoryStore struct {
	mu           sync.Mutex
	reservations map[string]reservationRecord
}

func newMemoryStore() *memoryStore {
	return &memoryStore{reservations: make(map[string]reservationRecord)}
}

func (m *memoryStore) save(_ context.Context, record reservationRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.reservations[record.id] = record

	return nil
}

func (m *memoryStore) get(_ context.Context, id string) (reservationRecord, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	record, ok := m.reservations[id]

	return record, ok, nil
}
