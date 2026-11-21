package inventory

import (
	"context"

	"example.com/seat-reservation/internal/invalidation"
	"github.com/jackc/pgx/v5"
)

const inventoryChannel = "seat_inventory_"

// RunPostgresInvalidations bridges committed seat changes into this replica's
// session hubs. Run once per PostgreSQL-backed Inventory until ctx is canceled.
func (s *SessionServer) RunPostgresInvalidations(ctx context.Context, config *pgx.ConnConfig) {
	invalidation.ListenPostgres(ctx, config, inventoryChannel, "seat-inventory-listener", func() {
		// A resync also wakes expiry workers to reread stored deadlines.
		for _, session := range s.sessions {
			session.changes.Notify()
		}
	}, func(sessionID string) {
		if session := s.sessions[sessionID]; session != nil {
			session.changes.Notify()
		}
	})
}
