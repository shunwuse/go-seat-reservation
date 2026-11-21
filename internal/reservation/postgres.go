package reservation

import (
	"context"
	"errors"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"example.com/seat-reservation/internal/invalidation"
	"example.com/seat-reservation/internal/requestlog"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type postgresStore struct {
	pool *pgxpool.Pool
}

// NewPostgresServer uses a pool connected to the reservation database.
// Apply the migrations in db/reservation before using it.
func NewPostgresServer(inventory inventoryv1.SeatInventoryServiceClient, pool *pgxpool.Pool) *Server {
	return &Server{inventory: inventory, store: &postgresStore{pool: pool}}
}

func (p *postgresStore) save(ctx context.Context, record reservationRecord) error {
	return p.writeChange(ctx, record.sessionID, func(tx pgx.Tx) error {
		return saveReservation(ctx, tx, record)
	})
}

func (p *postgresStore) writeChange(ctx context.Context, sessionID string, write func(pgx.Tx) error) error {
	err := pgx.BeginFunc(ctx, p.db(ctx), func(tx pgx.Tx) error {
		if err := write(tx); err != nil {
			return err
		}

		return invalidation.PublishPostgres(ctx, tx, reservationChannel, sessionID)
	})

	return storageError(ctx, err)
}

type reservationWriter interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func saveReservation(ctx context.Context, writer reservationWriter, record reservationRecord) error {
	// Replaying an earlier write must not undo a terminal state.
	_, err := writer.Exec(ctx, `
		INSERT INTO reservations (
			reservation_id, customer_id, session_id, seat_id, hold_id, expires_at, confirmed, released
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (reservation_id) DO UPDATE
		SET confirmed = reservations.confirmed OR EXCLUDED.confirmed,
		    released = reservations.released OR EXCLUDED.released
	`, record.id, record.customerID, record.sessionID, record.seatID, record.holdID, record.expiresAt, record.confirmed, record.released)

	return err
}

func (p *postgresStore) saveHoldIntent(ctx context.Context, intent holdIntent) error {
	_, err := p.db(ctx).Exec(ctx, `
		INSERT INTO reservation_hold_intents (reservation_id, customer_id, session_id, seat_id)
		VALUES ($1, $2, $3, $4)
	`, intent.id, intent.customerID, intent.sessionID, intent.seatID)

	return storageError(ctx, err)
}

func (p *postgresStore) listHoldIntents(ctx context.Context) ([]holdIntent, error) {
	rows, err := p.db(ctx).Query(ctx, `
		SELECT reservation_id, customer_id, session_id, seat_id
		FROM reservation_hold_intents ORDER BY reservation_id
	`)
	if err != nil {
		return nil, storageError(ctx, err)
	}

	intents, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (holdIntent, error) {
		var intent holdIntent
		err := row.Scan(&intent.id, &intent.customerID, &intent.sessionID, &intent.seatID)
		return intent, err
	})
	if err != nil {
		return nil, storageError(ctx, err)
	}

	return intents, nil
}

func (p *postgresStore) hasHoldIntent(ctx context.Context, id string) (bool, error) {
	var exists bool
	err := p.db(ctx).QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM reservation_hold_intents WHERE reservation_id = $1)
	`, id).Scan(&exists)

	return exists, storageError(ctx, err)
}

func (p *postgresStore) finishHold(ctx context.Context, record reservationRecord) error {
	return p.writeChange(ctx, record.sessionID, func(tx pgx.Tx) error {
		if err := saveReservation(ctx, tx, record); err != nil {
			return err
		}

		return deleteHoldIntent(ctx, tx, record.id)
	})
}

func (p *postgresStore) discardHoldIntent(ctx context.Context, id string) error {
	return storageError(ctx, deleteHoldIntent(ctx, p.db(ctx), id))
}

func deleteHoldIntent(ctx context.Context, writer reservationWriter, id string) error {
	_, err := writer.Exec(ctx, `DELETE FROM reservation_hold_intents WHERE reservation_id = $1`, id)

	return err
}

func (p *postgresStore) get(ctx context.Context, id string) (reservationRecord, bool, error) {
	record, err := scanReservation(p.db(ctx).QueryRow(ctx, `
		SELECT reservation_id, customer_id, session_id, seat_id, hold_id, expires_at, confirmed, released
		FROM reservations WHERE reservation_id = $1
	`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return reservationRecord{}, false, nil
	}
	if err != nil {
		return reservationRecord{}, false, storageError(ctx, err)
	}

	return record, true, nil
}

func (p *postgresStore) list(ctx context.Context, sessionID, customerID string) ([]reservationRecord, error) {
	rows, err := p.db(ctx).Query(ctx, `
		SELECT reservation_id, customer_id, session_id, seat_id, hold_id, expires_at, confirmed, released
		FROM reservations WHERE session_id = $1 AND customer_id = $2
		ORDER BY seat_id COLLATE "C", reservation_id COLLATE "C"
	`, sessionID, customerID)
	if err != nil {
		return nil, storageError(ctx, err)
	}

	records, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (reservationRecord, error) {
		return scanReservation(row)
	})
	if err != nil {
		return nil, storageError(ctx, err)
	}

	return records, nil
}

func scanReservation(row pgx.Row) (reservationRecord, error) {
	var record reservationRecord
	err := row.Scan(&record.id, &record.customerID, &record.sessionID, &record.seatID, &record.holdID, &record.expiresAt, &record.confirmed, &record.released)

	return record, err
}

func storageError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}

	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}

	requestlog.DatabaseError(ctx, "reservation storage error", err)

	return status.Error(codes.Unavailable, "reservation storage unavailable")
}
