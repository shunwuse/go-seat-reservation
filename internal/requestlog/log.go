package requestlog

import (
	"context"
	"io"
	"log/slog"
	"time"
)

func NewLogger(output io.Writer, service string) *slog.Logger {
	return slog.New(slog.NewJSONHandler(output, nil)).With("service", service)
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
