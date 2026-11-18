// Package invalidation fans out coalesced notifications within a process.
package invalidation

import "sync"

// Hub has a usable zero value and keeps at most one pending signal per subscriber.
type Hub struct {
	mu        sync.Mutex
	listeners map[chan struct{}]struct{}
}

func (h *Hub) Notify() {
	h.mu.Lock()
	defer h.mu.Unlock()

	for listener := range h.listeners {
		select {
		case listener <- struct{}{}:
		default:
		}
	}
}

func (h *Hub) Subscribe() (<-chan struct{}, func()) {
	listener := make(chan struct{}, 1)
	h.mu.Lock()
	if h.listeners == nil {
		h.listeners = make(map[chan struct{}]struct{})
	}
	h.listeners[listener] = struct{}{}
	h.mu.Unlock()

	return listener, func() {
		h.mu.Lock()
		defer h.mu.Unlock()

		delete(h.listeners, listener)
	}
}
