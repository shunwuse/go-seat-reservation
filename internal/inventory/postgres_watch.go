package inventory

import (
	"context"
	"time"

	"example.com/seat-reservation/internal/requestlog"
	"github.com/jackc/pgx/v5"
)

const (
	listenSetupTimeout = 3 * time.Second
	minListenBackoff   = 250 * time.Millisecond
	maxListenBackoff   = 5 * time.Second
)

// RunPostgresInvalidations bridges committed seat changes into this replica's
// session hubs. Run once per PostgreSQL-backed Inventory until ctx is canceled.
func (s *SessionServer) RunPostgresInvalidations(ctx context.Context, config *pgx.ConnConfig) {
	config = config.Copy()
	if config.RuntimeParams["application_name"] == "" {
		config.RuntimeParams["application_name"] = "seat-inventory-listener"
	}

	backoff := minListenBackoff
	for ctx.Err() == nil {
		listening, err := s.listenForPostgresInvalidations(ctx, config)
		if ctx.Err() != nil {
			return
		}
		requestlog.DatabaseError(ctx, "inventory notification listener disconnected", err)
		if listening {
			backoff = minListenBackoff
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, maxListenBackoff)
	}
}

func (s *SessionServer) listenForPostgresInvalidations(ctx context.Context, config *pgx.ConnConfig) (bool, error) {
	setup, done := context.WithTimeout(ctx, listenSetupTimeout)
	defer done()

	// LISTEN is connection state. Keep it off the RPC pool so no query can
	// borrow this connection, even with a one-connection pool.
	conn, err := pgx.ConnectConfig(setup, config)
	if err != nil {
		return false, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = conn.Close(cleanup)
	}()

	var channel string
	if err := conn.QueryRow(setup, `SELECT `+inventoryChannelSQL).Scan(&channel); err != nil {
		return false, err
	}
	if _, err := conn.Exec(setup, "LISTEN "+pgx.Identifier{channel}.Sanitize()); err != nil {
		return false, err
	}
	done()

	// Subscribe first, then invalidate. NOTIFY does not replay a missed interval.
	// The same signal wakes expiry workers to reschedule from stored deadlines.
	for _, session := range s.sessions {
		session.changes.Notify()
	}

	for {
		notification, err := conn.WaitForNotification(ctx)
		if err != nil {
			return true, err
		}
		if session := s.sessions[notification.Payload]; session != nil {
			session.changes.Notify()
		}
	}
}
