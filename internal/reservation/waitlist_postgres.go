package reservation

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// Rank counts only people still waiting ahead, within this session and seat.
// The same partial index used for queue heads covers the bounded range.
const waitingPosition = `1 + (
	SELECT count(*)::integer FROM reservation_waitlist AS ahead
	WHERE ahead.session_id = entry.session_id AND ahead.seat_id = entry.seat_id
		AND ahead.state = 'WAITING' AND ahead.queue_order < entry.queue_order
)`

func (p *postgresStore) addWaiter(ctx context.Context, entry waitlistEntry) (int32, error) {
	var position int32
	err := p.writeChange(ctx, entry.sessionID, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `
			INSERT INTO reservation_waitlist AS entry (entry_id, customer_id, session_id, seat_id, state)
			VALUES ($1, $2, $3, $4, $5)
			RETURNING `+waitingPosition, entry.id, entry.customerID, entry.sessionID, entry.seatID, entry.state).Scan(&position)
	})

	return position, err
}

const waitlistColumns = "entry_id, customer_id, session_id, seat_id, state"

func (p *postgresStore) customerWaitlist(ctx context.Context, sessionID, customerID string) ([]waitlistEntry, error) {
	return p.queryWaitlist(ctx, `SELECT `+waitlistColumns+`,
		CASE WHEN entry.state = 'WAITING' THEN `+waitingPosition+` ELSE 0 END
		FROM reservation_waitlist AS entry
		WHERE entry.session_id = $1 AND entry.customer_id = $2 ORDER BY entry.queue_order`, sessionID, customerID)
}

func (p *postgresStore) getWaiter(ctx context.Context, id, customerID string) (waitlistEntry, error) {
	row := p.db(ctx).QueryRow(ctx, `SELECT `+waitlistColumns+`, 0 FROM reservation_waitlist
		WHERE entry_id = $1 AND customer_id = $2`, id, customerID)

	return scanOptionalWaiter(ctx, row)
}

func (p *postgresStore) queueHead(ctx context.Context, seat seatKey) (waitlistEntry, error) {
	row := p.db(ctx).QueryRow(ctx, `SELECT `+waitlistColumns+`, 0 FROM reservation_waitlist
		WHERE session_id = $1 AND seat_id = $2 AND state = 'WAITING'
		ORDER BY queue_order LIMIT 1`, seat.sessionID, seat.seatID)

	return scanOptionalWaiter(ctx, row)
}

func (p *postgresStore) queueHeads(ctx context.Context) ([]waitlistEntry, error) {
	return p.queryWaitlist(ctx, `SELECT DISTINCT ON (session_id, seat_id) `+waitlistColumns+`, 0
		FROM reservation_waitlist WHERE state = 'WAITING'
		ORDER BY session_id, seat_id, queue_order`)
}

func (p *postgresStore) queryWaitlist(ctx context.Context, query string, args ...any) ([]waitlistEntry, error) {
	rows, err := p.db(ctx).Query(ctx, query, args...)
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
	err := row.Scan(&entry.id, &entry.customerID, &entry.sessionID, &entry.seatID, &entry.state, &entry.position)

	return entry, err
}

func (p *postgresStore) withdrawWaiter(ctx context.Context, entry waitlistEntry) error {
	return p.writeChange(ctx, entry.sessionID, func(tx pgx.Tx) error {
		return setWaiterState(ctx, tx, entry.id, withdrawn)
	})
}

func (p *postgresStore) finishWaitlistOffer(ctx context.Context, record reservationRecord) error {
	return p.writeChange(ctx, record.sessionID, func(tx pgx.Tx) error {
		if err := saveReservation(ctx, tx, record); err != nil {
			return err
		}

		return setWaiterState(ctx, tx, record.id, offered)
	})
}

func (p *postgresStore) closeWaitlist(ctx context.Context, seat seatKey) error {
	return p.writeChange(ctx, seat.sessionID, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE reservation_waitlist SET state = 'CLOSED'
			WHERE session_id = $1 AND seat_id = $2 AND state = 'WAITING'`, seat.sessionID, seat.seatID)

		return err
	})
}

func setWaiterState(ctx context.Context, writer reservationWriter, id string, state waitlistState) error {
	_, err := writer.Exec(ctx, `
		UPDATE reservation_waitlist SET state = $1 WHERE entry_id = $2 AND state = 'WAITING'
	`, state, id)

	return err
}
