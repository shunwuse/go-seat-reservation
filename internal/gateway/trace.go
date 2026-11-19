package gateway

import (
	"context"
	"slices"

	"example.com/seat-reservation/internal/requestlog"
	"github.com/99designs/gqlgen/graphql"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

func traceHoldOperations(tracer trace.Tracer) graphql.OperationMiddleware {
	return func(ctx context.Context, next graphql.OperationHandler) graphql.ResponseHandler {
		op := graphql.GetOperationContext(ctx)
		fields := graphql.CollectFields(op, op.Operation.SelectionSet, nil)
		if !slices.ContainsFunc(fields, func(field graphql.CollectedField) bool { return field.Name == "holdSeat" }) {
			return next(ctx)
		}

		ctx, span := tracer.Start(ctx, "GraphQL holdSeat",
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(attribute.String("request.id", requestlog.ID(ctx))),
		)
		respond := next(ctx)

		return func(ctx context.Context) *graphql.Response {
			defer span.End()

			response := respond(ctx)
			if outcome := graphOutcome(response); outcome != "OK" {
				span.SetStatus(codes.Error, outcome)
			}

			return response
		}
	}
}
