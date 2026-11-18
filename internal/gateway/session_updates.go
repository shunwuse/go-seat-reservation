package gateway

import (
	"context"
	"net/http"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
)

// SessionUpdates routes WebSockets and polls through a separate hub per session.
type SessionUpdates struct {
	hubs map[string]*SeatUpdates
}

func NewSessionUpdates(sessionIDs ...string) *SessionUpdates {
	hubs := make(map[string]*SeatUpdates, len(sessionIDs))
	for _, id := range sessionIDs {
		hubs[id] = NewSeatUpdates(id)
	}

	return &SessionUpdates{hubs: hubs}
}

func (s *SessionUpdates) StartPolling(ctx context.Context, inventory inventoryv1.SeatInventoryServiceClient) {
	for _, hub := range s.hubs {
		go PollSeatUpdates(ctx, inventory, hub)
	}
}

func (s *SessionUpdates) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	sessionID := r.URL.Query().Get("sessionId")
	if sessionID == "" {
		http.Error(w, "sessionId is required", http.StatusBadRequest)
		return
	}

	hub, ok := s.hubs[sessionID]
	if !ok {
		http.NotFound(w, r)
		return
	}

	hub.ServeHTTP(w, r)
}
