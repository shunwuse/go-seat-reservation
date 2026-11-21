package reservation

import "context"

type waitlistState string

const (
	waiting   waitlistState = "WAITING"
	offered   waitlistState = "OFFERED"
	withdrawn waitlistState = "WITHDRAWN"
	closed    waitlistState = "CLOSED"
)

type waitlistEntry struct {
	id, customerID, sessionID, seatID string
	state                             waitlistState
	position                          int32 // Read-time rank, not stored on the entry.
}

type waitlistStore interface {
	addWaiter(ctx context.Context, entry waitlistEntry) (int32, error)
	customerWaitlist(ctx context.Context, sessionID, customerID string) ([]waitlistEntry, error)
	getWaiter(ctx context.Context, id, customerID string) (waitlistEntry, error)
	queueHead(ctx context.Context, seat seatKey) (waitlistEntry, error)
	queueHeads(ctx context.Context) ([]waitlistEntry, error)
	withdrawWaiter(ctx context.Context, entry waitlistEntry) error
	finishWaitlistOffer(ctx context.Context, record reservationRecord) error
	closeWaitlist(ctx context.Context, seat seatKey) error
}

func (entry waitlistEntry) seat() seatKey {
	return seatKey{sessionID: entry.sessionID, seatID: entry.seatID}
}

func (m *memoryStore) addWaiter(_ context.Context, entry waitlistEntry) (int32, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	position := int32(1)
	for _, earlier := range m.queue {
		if earlier.seat() == entry.seat() && earlier.state == waiting {
			position++
		}
	}
	m.queue = append(m.queue, entry)

	return position, nil
}

func (m *memoryStore) customerWaitlist(_ context.Context, sessionID, customerID string) ([]waitlistEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var result []waitlistEntry
	positions := make(map[string]int32)
	for _, entry := range m.queue {
		if entry.sessionID != sessionID {
			continue
		}
		if entry.state == waiting {
			positions[entry.seatID]++
			entry.position = positions[entry.seatID]
		}
		if entry.customerID == customerID {
			result = append(result, entry)
		}
	}

	return result, nil
}

func (m *memoryStore) getWaiter(_ context.Context, id, customerID string) (waitlistEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, entry := range m.queue {
		if entry.id == id && entry.customerID == customerID {
			return entry, nil
		}
	}

	return waitlistEntry{}, nil
}

func (m *memoryStore) queueHead(_ context.Context, seat seatKey) (waitlistEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, entry := range m.queue {
		if entry.state == waiting && entry.seat() == seat {
			return entry, nil
		}
	}

	return waitlistEntry{}, nil
}

func (m *memoryStore) queueHeads(_ context.Context) ([]waitlistEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	seen := make(map[seatKey]bool)
	var heads []waitlistEntry
	for _, entry := range m.queue {
		if entry.state == waiting && !seen[entry.seat()] {
			heads = append(heads, entry)
			seen[entry.seat()] = true
		}
	}

	return heads, nil
}

func (m *memoryStore) withdrawWaiter(_ context.Context, entry waitlistEntry) error {
	id := entry.id
	m.mu.Lock()
	defer m.mu.Unlock()

	m.setWaiterState(id, withdrawn)

	return nil
}

func (m *memoryStore) finishWaitlistOffer(_ context.Context, record reservationRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.reservations[record.id]; !exists {
		m.reservations[record.id] = record
	}
	m.setWaiterState(record.id, offered)

	return nil
}

func (m *memoryStore) closeWaitlist(_ context.Context, seat seatKey) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	for i := range m.queue {
		if m.queue[i].state == waiting && m.queue[i].seat() == seat {
			m.queue[i].state = closed
		}
	}

	return nil
}

func (m *memoryStore) setWaiterState(id string, state waitlistState) {
	for i := range m.queue {
		if m.queue[i].id == id && m.queue[i].state == waiting {
			m.queue[i].state = state
			return
		}
	}
}
