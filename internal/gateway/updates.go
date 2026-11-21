package gateway

import (
	"context"
	"net/http"
	"time"

	"example.com/seat-reservation/internal/invalidation"
	"github.com/coder/websocket"
)

const seatMapChanged = `{"type":"seatMapChanged"}`
const browserUpdateWriteTimeout = 2 * time.Second

// SeatUpdates broadcasts undurable invalidations for one session.
type SeatUpdates struct {
	sessionID string
	changes   invalidation.Hub
}

func NewSeatUpdates(sessionID string) *SeatUpdates {
	return &SeatUpdates{sessionID: sessionID}
}

func (h *SeatUpdates) Notify() {
	h.changes.Notify()
}

func (h *SeatUpdates) subscribe() (<-chan struct{}, func()) {
	return h.changes.Subscribe()
}

func (h *SeatUpdates) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	sessionID := r.URL.Query().Get("sessionId")
	if sessionID == "" {
		http.Error(w, "sessionId is required", http.StatusBadRequest)
		return
	}
	if sessionID != h.sessionID {
		http.NotFound(w, r)
		return
	}

	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer conn.CloseNow()

	updates, unsubscribe := h.subscribe()
	defer unsubscribe()

	ctx := conn.CloseRead(r.Context())
	pings := time.NewTicker(25 * time.Second)
	defer pings.Stop()

	// A new connection needs a snapshot, even if no change is being broadcast.
	if err := sendSeatInvalidation(ctx, conn); err != nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-updates:
			if err := sendSeatInvalidation(ctx, conn); err != nil {
				return
			}
		case <-pings.C:
			pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := conn.Ping(pingCtx)
			cancel()
			if err != nil {
				return
			}
		}
	}
}

func sendSeatInvalidation(ctx context.Context, conn *websocket.Conn) error {
	writeCtx, cancel := context.WithTimeout(ctx, browserUpdateWriteTimeout)
	defer cancel()

	return conn.Write(writeCtx, websocket.MessageText, []byte(seatMapChanged))
}
