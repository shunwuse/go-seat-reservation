package inventory

import (
	"context"
	"errors"
	"fmt"
	"time"

	"example.com/seat-reservation/internal/requestlog"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type postgresStore struct {
	pool      *pgxpool.Pool
	sessionID string
}

// NewPostgresServer seeds the configured seats without resetting existing holds.
// Apply the migrations in db/inventory before starting it.
func NewPostgresServer(ctx context.Context, pool *pgxpool.Pool, sessionID string, seatIDs []string) (*Server, error) {
	if err := seedSeats(ctx, pool, sessionID, seatIDs); err != nil {
		return nil, fmt.Errorf("seed inventory: %w", err)
	}
	store := &postgresStore{pool: pool, sessionID: sessionID}

	// Match PostgreSQL's timestamp precision so the first response and replay agree.
	now := func() time.Time { return time.Now().Truncate(time.Microsecond) }

	return newServer(sessionID, seatIDs, now, store), nil
}

func seedSeats(ctx context.Context, pool *pgxpool.Pool, sessionID string, seatIDs []string) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			INSERT INTO inventory_sessions (session_id) VALUES ($1) ON CONFLICT DO NOTHING
		`, sessionID); err != nil {
			return err
		}

		for _, seatID := range seatIDs {
			if _, err := tx.Exec(ctx, `
				INSERT INTO inventory_seats (session_id, seat_id) VALUES ($1, $2) ON CONFLICT DO NOTHING
			`, sessionID, seatID); err != nil {
				return err
			}
		}

		return nil
	})
}

func (p *postgresStore) view(ctx context.Context, read func(map[string]seatHold)) error {
	// Keep a writer from confirming a hold between reading its row and checking expiry.
	return p.withSessionLock(ctx, `SELECT session_id FROM inventory_sessions WHERE session_id = $1 FOR SHARE`, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT seat_id, hold_id, expires_at, booked
			FROM inventory_seats WHERE session_id = $1 AND hold_id IS NOT NULL
		`, p.sessionID)
		if err != nil {
			return err
		}
		defer rows.Close()

		holds := make(map[string]seatHold)
		for rows.Next() {
			var seatID string
			var hold seatHold
			if err := rows.Scan(&seatID, &hold.id, &hold.expiresAt, &hold.booked); err != nil {
				return err
			}
			holds[seatID] = hold
		}
		if err := rows.Err(); err != nil {
			return err
		}

		read(holds)

		return nil
	})
}

func (p *postgresStore) update(ctx context.Context, apply func(seatTx) error) error {
	// Serialize writes within a session, including requests that reuse an operation ID for different seats.
	return p.withSessionLock(ctx, `SELECT session_id FROM inventory_sessions WHERE session_id = $1 FOR UPDATE`, func(tx pgx.Tx) error {
		seats := &postgresTx{ctx: ctx, tx: tx, sessionID: p.sessionID}
		if err := apply(seats); err != nil || !seats.changed {
			return err
		}

		// PostgreSQL delivers the hint only if the seat transaction commits.
		_, err := tx.Exec(ctx, `SELECT pg_notify(`+inventoryChannelSQL+`, $1)`, p.sessionID)

		return err
	})
}

func (p *postgresStore) withSessionLock(ctx context.Context, lockQuery string, apply func(pgx.Tx) error) error {
	err := pgx.BeginTxFunc(ctx, p.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		var locked string
		if err := tx.QueryRow(ctx, lockQuery, p.sessionID).Scan(&locked); err != nil {
			return err
		}
		return apply(tx)
	})
	if err == nil {
		return nil
	}

	if _, ok := status.FromError(err); ok {
		return err
	}
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}

	requestlog.DatabaseError(ctx, "inventory storage error", err)

	return status.Error(codes.Unavailable, "inventory storage unavailable")
}

// NOTIFY is database-wide. Scope the channel to this store's schema as well.
const inventoryChannelSQL = `'seat_inventory_' || md5(current_schema()::text)`

type postgresTx struct {
	ctx       context.Context
	tx        pgx.Tx
	sessionID string
	changed   bool
}

func (p postgresTx) getHold(seatID string) (seatHold, error) {
	var hold seatHold

	err := p.tx.QueryRow(p.ctx, `
		SELECT COALESCE(hold_id, ''), COALESCE(expires_at, 'epoch'::timestamptz), booked
		FROM inventory_seats WHERE session_id = $1 AND seat_id = $2
	`, p.sessionID, seatID).Scan(&hold.id, &hold.expiresAt, &hold.booked)

	return hold, err
}

func (p *postgresTx) saveHold(seatID string, hold seatHold) error {
	_, err := p.tx.Exec(p.ctx, `
		UPDATE inventory_seats SET hold_id = $3, expires_at = $4, booked = $5
		WHERE session_id = $1 AND seat_id = $2
	`, p.sessionID, seatID, hold.id, hold.expiresAt, hold.booked)
	if err == nil {
		p.changed = true
	}

	return err
}

func (p postgresTx) wasReleased(seatID, holdID string) (bool, error) {
	var exists bool

	err := p.tx.QueryRow(p.ctx, `
		SELECT EXISTS (
			SELECT 1 FROM inventory_hold_releases
			WHERE session_id = $1 AND seat_id = $2 AND hold_id = $3
		)
	`, p.sessionID, seatID, holdID).Scan(&exists)

	return exists, err
}

func (p *postgresTx) releaseHold(seatID, holdID string) error {
	if _, err := p.tx.Exec(p.ctx, `
		UPDATE inventory_seats SET hold_id = NULL, expires_at = NULL
		WHERE session_id = $1 AND seat_id = $2
	`, p.sessionID, seatID); err != nil {
		return err
	}

	p.changed = true

	return p.rememberRelease(seatID, holdID)
}

func (p postgresTx) rememberRelease(seatID, holdID string) error {
	_, err := p.tx.Exec(p.ctx, `
		INSERT INTO inventory_hold_releases (session_id, seat_id, hold_id)
		VALUES ($1, $2, $3)
	`, p.sessionID, seatID, holdID)

	return err
}

func (p postgresTx) getOperation(id string) (holdResult, bool, error) {
	var result holdResult

	err := p.tx.QueryRow(p.ctx, `
		SELECT seat_id, COALESCE(hold_id, ''), COALESCE(expires_at, 'epoch'::timestamptz)
		FROM inventory_hold_operations WHERE session_id = $1 AND operation_id = $2
	`, p.sessionID, id).Scan(&result.seatID, &result.hold.id, &result.hold.expiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return holdResult{}, false, nil
	}

	return result, err == nil, err
}

func (p postgresTx) saveOperation(id string, result holdResult) error {
	var expiresAt *time.Time
	if result.hold.id != "" {
		expiresAt = &result.hold.expiresAt
	}

	_, err := p.tx.Exec(p.ctx, `
		INSERT INTO inventory_hold_operations (session_id, operation_id, seat_id, hold_id, expires_at)
		VALUES ($1, $2, $3, NULLIF($4, ''), $5)
	`, p.sessionID, id, result.seatID, result.hold.id, expiresAt)

	return err
}
