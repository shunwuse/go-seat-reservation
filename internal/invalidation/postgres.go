package invalidation

import (
	"context"
	"time"

	"example.com/seat-reservation/internal/requestlog"
	"github.com/jackc/pgx/v5"
)

const channelSQL = `$1::text || md5(current_schema()::text)`

// PublishPostgres records a session hint in the same transaction as the write.
// PostgreSQL delivers the hint only after that transaction commits.
func PublishPostgres(ctx context.Context, tx pgx.Tx, prefix, sessionID string) error {
	_, err := tx.Exec(ctx, `SELECT pg_notify(`+channelSQL+`, $2)`, prefix, sessionID)

	return err
}

// ListenPostgres owns one connection, not a checkout from the RPC pool. It
// invalidates on each successful registration because NOTIFY cannot replay a gap.
func ListenPostgres(ctx context.Context, config *pgx.ConnConfig, prefix, applicationName string, ready func(), notify func(string)) {
	config = config.Copy()
	if config.RuntimeParams["application_name"] == "" {
		config.RuntimeParams["application_name"] = applicationName
	}

	const minBackoff = 250 * time.Millisecond
	const maxBackoff = 5 * time.Second
	backoff := minBackoff
	for ctx.Err() == nil {
		listening, err := listenPostgres(ctx, config, prefix, ready, notify)
		if ctx.Err() != nil {
			return
		}
		requestlog.DatabaseError(ctx, "postgres notification listener disconnected", err)
		if listening {
			backoff = minBackoff
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

func listenPostgres(ctx context.Context, config *pgx.ConnConfig, prefix string, ready func(), notify func(string)) (bool, error) {
	setup, done := context.WithTimeout(ctx, 3*time.Second)
	defer done()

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
	if err := conn.QueryRow(setup, `SELECT `+channelSQL, prefix).Scan(&channel); err != nil {
		return false, err
	}
	if _, err := conn.Exec(setup, "LISTEN "+pgx.Identifier{channel}.Sanitize()); err != nil {
		return false, err
	}
	done()
	ready()

	for {
		notification, err := conn.WaitForNotification(ctx)
		if err != nil {
			return true, err
		}
		notify(notification.Payload)
	}
}
