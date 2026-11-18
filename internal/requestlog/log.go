package requestlog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"
)

func NewLogger(output io.Writer, service string) *slog.Logger {
	return slog.New(slog.NewJSONHandler(output, nil)).With("service", service)
}

// DatabaseError keeps driver details that may contain query data out of logs.
func DatabaseError(ctx context.Context, message string, err error) {
	attrs := []slog.Attr{
		slog.String("request_id", ID(ctx)),
		slog.String("error_type", fmt.Sprintf("%T", err)),
	}
	var sqlError interface{ SQLState() string }
	if errors.As(err, &sqlError) {
		attrs = append(attrs, slog.String("sqlstate", sqlError.SQLState()))
	}

	slog.LogAttrs(ctx, slog.LevelError, message, attrs...)
}

func Record(ctx context.Context, logger *slog.Logger, level slog.Level, transport, scope, operation, outcome string, elapsed time.Duration) {
	logger.LogAttrs(ctx, level, "request completed",
		slog.String("request_id", ID(ctx)),
		slog.String("transport", transport),
		slog.String("scope", scope),
		slog.String("operation", operation),
		slog.String("status", outcome),
		slog.Float64("duration_ms", float64(elapsed)/float64(time.Millisecond)),
	)
}
