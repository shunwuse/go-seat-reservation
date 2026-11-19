package requestlog

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/trace"
)

func NewLogger(output io.Writer, service string) *slog.Logger {
	return slog.New(slog.NewJSONHandler(output, nil)).With("service", service)
}

// DatabaseError keeps driver details that may contain query data out of logs.
func DatabaseError(ctx context.Context, message string, err error) {
	attrs := append(requestAttributes(ctx), slog.String("error_type", fmt.Sprintf("%T", err)))
	var sqlError interface{ SQLState() string }
	if errors.As(err, &sqlError) {
		attrs = append(attrs, slog.String("sqlstate", sqlError.SQLState()))
	}

	slog.LogAttrs(ctx, slog.LevelError, message, attrs...)
}

func Record(ctx context.Context, logger *slog.Logger, level slog.Level, transport, scope, operation, outcome string, elapsed time.Duration) {
	attrs := append(requestAttributes(ctx),
		slog.String("transport", transport),
		slog.String("scope", scope),
		slog.String("operation", operation),
		slog.String("status", outcome),
		slog.Float64("duration_ms", float64(elapsed)/float64(time.Millisecond)),
	)
	logger.LogAttrs(ctx, level, "request completed", attrs...)
}

func requestAttributes(ctx context.Context) []slog.Attr {
	attrs := []slog.Attr{slog.String("request_id", ID(ctx))}
	if span := trace.SpanContextFromContext(ctx); span.IsValid() {
		attrs = append(attrs, slog.String("trace_id", span.TraceID().String()))
	}

	return attrs
}
