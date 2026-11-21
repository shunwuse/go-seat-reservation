package gateway

import (
	"context"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"example.com/seat-reservation/internal/gateway/graph"
	"example.com/seat-reservation/internal/requestlog"
	"github.com/99designs/gqlgen/graphql"
	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/handler/transport"
	"github.com/vektah/gqlparser/v2/ast"
	"go.opentelemetry.io/otel/trace"
)

func GraphQLHandler(resolver *Resolver, logger *slog.Logger, provider trace.TracerProvider) http.Handler {
	server := handler.New(graph.NewExecutableSchema(graph.Config{Resolvers: resolver}))
	server.AddTransport(transport.POST{})
	server.AroundOperations(func(ctx context.Context, next graphql.OperationHandler) graphql.ResponseHandler {
		if graphql.GetOperationContext(ctx).Operation.Operation == ast.Subscription {
			return graphql.OneShot(graphql.ErrorResponse(ctx, "subscriptions require the GraphQL WebSocket transport"))
		}

		return next(ctx)
	})
	if provider != nil {
		server.AroundOperations(traceHoldOperations(provider.Tracer("seat-reservation/gateway")))
	}

	server.AroundResponses(func(ctx context.Context, next graphql.ResponseHandler) *graphql.Response {
		start := time.Now()
		response := next(ctx)
		outcome := graphOutcome(response)

		level := slog.LevelInfo
		if outcome == "INTERNAL_SERVER_ERROR" || outcome == "SERVICE_UNAVAILABLE" {
			level = slog.LevelError
		}

		requestlog.Record(ctx, logger, level, "graphql", "request", graphOperation(ctx), outcome, time.Since(start))

		return response
	})

	return requestlog.HTTP(server)
}

func graphOperation(ctx context.Context) string {
	if !graphql.HasOperationContext(ctx) {
		return "graphql"
	}
	op := graphql.GetOperationContext(ctx)
	if op.Operation == nil || op.Stats.Validation.End.IsZero() {
		return "graphql"
	}

	// Schema field names describe the work without logging client-supplied names,
	// aliases, literals, or variables.
	var fields []string
	for _, field := range graphql.CollectFields(op, op.Operation.SelectionSet, nil) {
		if !slices.Contains(fields, field.Name) {
			fields = append(fields, field.Name)
		}
	}
	if len(fields) == 0 {
		return string(op.Operation.Operation)
	}

	return strings.Join(fields, ",")
}

func graphOutcome(response *graphql.Response) string {
	if response == nil {
		return "ERROR"
	}
	if len(response.Errors) == 0 {
		return "OK"
	}

	code, _ := response.Errors[0].Extensions["code"].(string)
	switch code {
	case "BAD_USER_INPUT", "NOT_FOUND", "CONFLICT", "SERVICE_UNAVAILABLE", "INTERNAL_SERVER_ERROR",
		"GRAPHQL_VALIDATION_FAILED", "GRAPHQL_PARSE_FAILED":
		return code
	default:
		return "ERROR"
	}
}
