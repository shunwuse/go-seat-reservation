package reservation

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The guard lives on the same connection as the scoped storage calls. An
// intent must commit before the Inventory RPC, so a transaction lock cannot
// span the workflow. If this connection dies, scoped writes must fail rather
// than borrow a new connection and continue without the lock.
type guardedDB struct {
	store *postgresStore
	conn  *pgxpool.Conn
}

type guardedDBKey struct{}

type reservationDB interface {
	reservationWriter
	Begin(context.Context) (pgx.Tx, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

func (p *postgresStore) db(ctx context.Context) reservationDB {
	if guard, ok := ctx.Value(guardedDBKey{}).(guardedDB); ok && guard.store == p {
		return guard.conn
	}

	return p.pool
}

// Advisory keys are database-wide; include the schema and use a reservation
// namespace. A hash collision only serializes two independent seats.
const lockKeys = `(hashtext(current_schema()::text || ':reservation:' || $1::text), hashtext($2::text))`

func (p *postgresStore) guardSeat(ctx context.Context, seat seatKey, background bool) (context.Context, func(), error) {
	conn, err := p.pool.Acquire(ctx)
	if err != nil {
		return ctx, nil, storageError(ctx, err)
	}

	if background {
		var locked bool
		err = conn.QueryRow(ctx, `SELECT pg_try_advisory_lock`+lockKeys, seat.sessionID, seat.seatID).Scan(&locked)
		if err == nil && !locked {
			conn.Release()

			return ctx, nil, nil
		}
	} else {
		_, err = conn.Exec(ctx, `SELECT pg_advisory_lock`+lockKeys, seat.sessionID, seat.seatID)
	}
	if err != nil {
		// Cancellation can race a successful acquisition. Never put a
		// possibly locked connection back into the pool.
		dropGuardConnection(conn)

		return ctx, nil, storageError(ctx, err)
	}

	unlock := func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()

		var released bool
		if err := conn.QueryRow(cleanup, `SELECT pg_advisory_unlock`+lockKeys, seat.sessionID, seat.seatID).Scan(&released); err != nil || !released {
			dropGuardConnection(conn)
			return
		}
		conn.Release()
	}

	return context.WithValue(ctx, guardedDBKey{}, guardedDB{p, conn}), unlock, nil
}

func dropGuardConnection(conn *pgxpool.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = conn.Hijack().Close(ctx)
}

func (s *Server) guardSeat(ctx context.Context, seat seatKey, background bool) (context.Context, func(), error) {
	if store, ok := s.store.(*postgresStore); ok {
		return store.guardSeat(ctx, seat, background)
	}

	unlock, err := s.seatGuards.acquire(ctx, seat)

	return ctx, unlock, err
}
