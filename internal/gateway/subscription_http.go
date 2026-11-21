package gateway

import (
	"context"
	"net/http"
	"strings"
	"time"

	"example.com/seat-reservation/internal/gateway/graph"
	"github.com/99designs/gqlgen/graphql"
	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/handler/transport"
	"github.com/coder/websocket"
	"github.com/vektah/gqlparser/v2/ast"
)

const graphqlSocketProtocol = "graphql-transport-ws"

func subscriptionGraphQLHandler(resolver *Resolver, updates *SessionUpdates) http.Handler {
	subscriptions := *resolver
	subscriptions.updates = updates
	server := handler.New(graph.NewExecutableSchema(graph.Config{Resolvers: &subscriptions}))
	const initTimeout = 5 * time.Second
	const pingInterval = 25 * time.Second
	limit := int64(16 * 1024)
	server.AddTransport(transport.Websocket{
		Implementation: subscriptionSocket{transport.CoderWebsocketImplementation{
			AcceptOptions: websocket.AcceptOptions{Subprotocols: []string{graphqlSocketProtocol}},
		}},
		InitTimeout:      initTimeout,
		PingPongInterval: pingInterval,
		PayloadReadLimit: &limit,
	})
	server.AroundOperations(func(ctx context.Context, next graphql.OperationHandler) graphql.ResponseHandler {
		if graphql.GetOperationContext(ctx).Operation.Operation != ast.Subscription {
			return graphql.OneShot(graphql.ErrorResponse(ctx, "queries and mutations require POST"))
		}

		return next(ctx)
	})

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") || !offersGraphQLSocket(r.Header) {
			http.Error(w, "graphql-transport-ws WebSocket required", http.StatusBadRequest)
			return
		}

		server.ServeHTTP(w, r)
	})
}

func offersGraphQLSocket(header http.Header) bool {
	for _, value := range header.Values("Sec-WebSocket-Protocol") {
		for _, protocol := range strings.Split(value, ",") {
			if strings.TrimSpace(protocol) == graphqlSocketProtocol {
				return true
			}
		}
	}

	return false
}
