package reservation

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

func (p *postgresStore) addWaiter(ctx context.Context, entry waitlistEntry) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO reservation_waitlist (entry_id, customer_id, session_id, seat_id, state)
		VALUES ($1, $2, $3, $4, $5)
	`, entry.id, entry.customerID, entry.sessionID, entry.seatID, entry.state)

	return storageError(ctx, err)
}

const waitlistColumns = "entry_id, customer_id, session_id, seat_id, state"

func (p *postgresStore) customerWaitlist(ctx context.Context, sessionID, customerID string) ([]waitlistEntry, error) {
	return p.queryWaitlist(ctx, `SELECT `+waitlistColumns+` FROM reservation_waitlist
		WHERE session_id = $1 AND customer_id = $2 ORDER BY queue_order`, sessionID, customerID)
}

func (p *postgresStore) getWaiter(ctx context.Context, id, customerID string) (waitlistEntry, error) {
	row := p.pool.QueryRow(ctx, `SELECT `+waitlistColumns+` FROM reservation_waitlist
		WHERE entry_id = $1 AND customer_id = $2`, id, customerID)

	return scanOptionalWaiter(ctx, row)
}

func (p *postgresStore) queueHead(ctx context.Context, seat seatKey) (waitlistEntry, error) {
	row := p.pool.QueryRow(ctx, `SELECT `+waitlistColumns+` FROM reservation_waitlist
		WHERE session_id = $1 AND seat_id = $2 AND state = 'WAITING'
		ORDER BY queue_order LIMIT 1`, seat.sessionID, seat.seatID)

	return scanOptionalWaiter(ctx, row)
}

func (p *postgresStore) queueHeads(ctx context.Context) ([]waitlistEntry, error) {
	return p.queryWaitlist(ctx, `SELECT DISTINCT ON (session_id, seat_id) `+waitlistColumns+`
		FROM reservation_waitlist WHERE state = 'WAITING'
		ORDER BY session_id, seat_id, queue_order`)
}

func (p *postgresStore) queryWaitlist(ctx context.Context, query string, args ...any) ([]waitlistEntry, error) {
	rows, err := p.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, storageError(ctx, err)
	}

	entries, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (waitlistEntry, error) {
		return scanWaiter(row)
	})

	return entries, storageError(ctx, err)
}

func scanOptionalWaiter(ctx context.Context, row pgx.Row) (waitlistEntry, error) {
	entry, err := scanWaiter(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return waitlistEntry{}, nil
	}

	return entry, storageError(ctx, err)
}

func scanWaiter(row pgx.Row) (waitlistEntry, error) {
	var entry waitlistEntry
	err := row.Scan(&entry.id, &entry.customerID, &entry.sessionID, &entry.seatID, &entry.state)

	return entry, err
}

func (p *postgresStore) withdrawWaiter(ctx context.Context, id string) error {
	return storageError(ctx, setWaiterState(ctx, p.pool, id, withdrawn))
}

func (p *postgresStore) finishWaitlistOffer(ctx context.Context, record reservationRecord) error {
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		if err := saveReservation(ctx, tx, record); err != nil {
			return err
		}

		return setWaiterState(ctx, tx, record.id, offered)
	})

	return storageError(ctx, err)
}

func (p *postgresStore) closeWaitlist(ctx context.Context, seat seatKey) error {
	_, err := p.pool.Exec(ctx, `UPDATE reservation_waitlist SET state = 'CLOSED'
		WHERE session_id = $1 AND seat_id = $2 AND state = 'WAITING'`, seat.sessionID, seat.seatID)

	return storageError(ctx, err)
}

func setWaiterState(ctx context.Context, writer reservationWriter, id string, state waitlistState) error {
	_, err := writer.Exec(ctx, `
		UPDATE reservation_waitlist SET state = $1 WHERE entry_id = $2 AND state = 'WAITING'
	`, state, id)

	return err
}
