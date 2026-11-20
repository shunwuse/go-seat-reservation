package gateway

import (
	"context"
	"net/http"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
)

// SessionUpdates bridges service invalidations to the WebSocket hub for each session.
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

func (s *SessionUpdates) Notify(sessionID string) {
	if hub := s.hubs[sessionID]; hub != nil {
		hub.Notify()
	}
}

func (s *SessionUpdates) StartWatching(ctx context.Context, inventory inventoryv1.SeatInventoryServiceClient) {
	for _, hub := range s.hubs {
		go watchSeatChanges(ctx, inventory, hub)
	}
}

func (s *SessionUpdates) StartWatchingReservations(ctx context.Context, reservation reservationv1.ReservationServiceClient) {
	for _, hub := range s.hubs {
		go watchReservationChanges(ctx, reservation, hub)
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
