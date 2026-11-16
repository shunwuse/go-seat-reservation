package reservation

import (
	"context"
	"errors"
	"log/slog"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type postgresStore struct {
	pool *pgxpool.Pool
}

// NewPostgresServer uses a pool connected to the reservation database.
// Apply db/reservation/001_init.sql before using it.
func NewPostgresServer(inventory inventoryv1.SeatInventoryServiceClient, pool *pgxpool.Pool) *Server {
	return &Server{inventory: inventory, store: &postgresStore{pool: pool}}
}

func (p *postgresStore) save(ctx context.Context, record reservationRecord) error {
	// Only confirmation can change after a reservation has been created.
	_, err := p.pool.Exec(ctx, `
		INSERT INTO reservations (
			reservation_id, customer_id, session_id, seat_id, hold_id, expires_at, confirmed
		) VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (reservation_id) DO UPDATE
		SET confirmed = reservations.confirmed OR EXCLUDED.confirmed
	`, record.id, record.customerID, record.sessionID, record.seatID, record.holdID, record.expiresAt, record.confirmed)

	return storageError(ctx, err)
}

func (p *postgresStore) get(ctx context.Context, id string) (reservationRecord, bool, error) {
	var record reservationRecord

	err := p.pool.QueryRow(ctx, `
		SELECT reservation_id, customer_id, session_id, seat_id, hold_id, expires_at, confirmed
		FROM reservations WHERE reservation_id = $1
	`, id).Scan(&record.id, &record.customerID, &record.sessionID, &record.seatID, &record.holdID, &record.expiresAt, &record.confirmed)
	if errors.Is(err, pgx.ErrNoRows) {
		return reservationRecord{}, false, nil
	}
	if err != nil {
		return reservationRecord{}, false, storageError(ctx, err)
	}

	return record, true, nil
}

func storageError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}

	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}

	slog.ErrorContext(ctx, "reservation storage error", "error", err)

	return status.Error(codes.Unavailable, "reservation storage unavailable")
}
