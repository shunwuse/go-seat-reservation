package inventory

import (
	"context"
	"sync"
	"time"
)

type seatHold struct {
	id        string
	expiresAt time.Time
	booked    bool
}

func (h seatHold) active(now time.Time) bool {
	return h.id != "" && (h.booked || now.Before(h.expiresAt))
}

type holdResult struct {
	seatID string
	hold   seatHold
}

// A seatStore is scoped to one session. The view callback must not modify or
// retain the map. An update keeps the seat and operation result together.
type seatStore interface {
	view(ctx context.Context, read func(map[string]seatHold)) error
	update(ctx context.Context, apply func(seatTx) error) error
}

type seatTx interface {
	getHold(seatID string) (seatHold, error)
	saveHold(seatID string, hold seatHold) error
	getOperation(operationID string) (holdResult, bool, error)
	saveOperation(operationID string, result holdResult) error
}

type memoryStore struct {
	mu         sync.Mutex
	holds      map[string]seatHold
	operations map[string]holdResult
}

func newMemoryStore() *memoryStore {
	return &memoryStore{
		holds:      make(map[string]seatHold),
		operations: make(map[string]holdResult),
	}
}

func (m *memoryStore) view(_ context.Context, read func(map[string]seatHold)) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	read(m.holds)
	return nil
}

func (m *memoryStore) update(_ context.Context, apply func(seatTx) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return apply(m)
}

func (m *memoryStore) getHold(seatID string) (seatHold, error) {
	return m.holds[seatID], nil
}

func (m *memoryStore) saveHold(seatID string, hold seatHold) error {
	m.holds[seatID] = hold
	return nil
}

func (m *memoryStore) getOperation(id string) (holdResult, bool, error) {
	result, ok := m.operations[id]
	return result, ok, nil
}

func (m *memoryStore) saveOperation(id string, result holdResult) error {
	m.operations[id] = result
	return nil
}
