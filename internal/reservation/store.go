package reservation

import (
	"cmp"
	"context"
	"slices"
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
	released   bool
}

type holdIntent struct {
	id         string
	customerID string
	sessionID  string
	seatID     string
}

type reservationStore interface {
	waitlistStore
	save(ctx context.Context, record reservationRecord) error
	get(ctx context.Context, id string) (reservationRecord, bool, error)
	list(ctx context.Context, sessionID, customerID string) ([]reservationRecord, error)
	saveHoldIntent(ctx context.Context, intent holdIntent) error
	listHoldIntents(ctx context.Context) ([]holdIntent, error)
	hasHoldIntent(ctx context.Context, id string) (bool, error)
	finishHold(ctx context.Context, record reservationRecord) error
	discardHoldIntent(ctx context.Context, id string) error
}

type memoryStore struct {
	mu           sync.Mutex
	reservations map[string]reservationRecord
	holdIntents  map[string]holdIntent
	queue        []waitlistEntry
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

func (m *memoryStore) list(_ context.Context, sessionID, customerID string) ([]reservationRecord, error) {
	m.mu.Lock()
	var records []reservationRecord
	for _, record := range m.reservations {
		if record.sessionID == sessionID && record.customerID == customerID {
			records = append(records, record)
		}
	}
	m.mu.Unlock()

	slices.SortFunc(records, func(a, b reservationRecord) int {
		if bySeat := cmp.Compare(a.seatID, b.seatID); bySeat != 0 {
			return bySeat
		}
		return cmp.Compare(a.id, b.id)
	})

	return records, nil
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

func (m *memoryStore) hasHoldIntent(_ context.Context, id string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	_, exists := m.holdIntents[id]

	return exists, nil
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
