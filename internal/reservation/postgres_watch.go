package reservation

import (
	"context"

	"example.com/seat-reservation/internal/invalidation"
	"example.com/seat-reservation/internal/sessioncatalog"
	"github.com/jackc/pgx/v5"
)

const reservationChannel = "seat_reservation_"

// RunPostgresInvalidations wakes local workers and streams after commits made
// on any replica, including on the local process.
func (s *Server) RunPostgresInvalidations(ctx context.Context, config *pgx.ConnConfig) {
	invalidation.ListenPostgres(ctx, config, reservationChannel, "seat-reservation-listener", func() {
		for _, session := range sessioncatalog.All() {
			s.reservationHub(session.ID).Notify()
		}
		s.waitlistWake.Notify()
	}, func(sessionID string) {
		if sessioncatalog.Contains(sessionID) {
			s.reservationHub(sessionID).Notify()
			s.waitlistWake.Notify()
		}
	})
}
