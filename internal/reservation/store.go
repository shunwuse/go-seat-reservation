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

type holdIntent struct {
	id         string
	customerID string
	sessionID  string
	seatID     string
}

type reservationStore interface {
	save(ctx context.Context, record reservationRecord) error
	get(ctx context.Context, id string) (reservationRecord, bool, error)
	saveHoldIntent(ctx context.Context, intent holdIntent) error
	listHoldIntents(ctx context.Context) ([]holdIntent, error)
	finishHold(ctx context.Context, record reservationRecord) error
	discardHoldIntent(ctx context.Context, id string) error
}

type memoryStore struct {
	mu           sync.Mutex
	reservations map[string]reservationRecord
	holdIntents  map[string]holdIntent
}

func newMemoryStore() *memoryStore {
	return &memoryStore{
		reservations: make(map[string]reservationRecord),
		holdIntents:  make(map[string]holdIntent),
	}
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

func (m *memoryStore) saveHoldIntent(_ context.Context, intent holdIntent) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.holdIntents[intent.id] = intent
	return nil
}

func (m *memoryStore) listHoldIntents(_ context.Context) ([]holdIntent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	intents := make([]holdIntent, 0, len(m.holdIntents))
	for _, intent := range m.holdIntents {
		intents = append(intents, intent)
	}

	return intents, nil
}

func (m *memoryStore) finishHold(_ context.Context, record reservationRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.reservations[record.id]; !exists {
		m.reservations[record.id] = record
	}

	delete(m.holdIntents, record.id)

	return nil
}

func (m *memoryStore) discardHoldIntent(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.holdIntents, id)

	return nil
}
