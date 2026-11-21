package gateway

import (
	"fmt"
	"log/slog"
	"net/http"

	"go.opentelemetry.io/otel/trace"
)

type BrowserUpdates string

const (
	SocketUpdates       BrowserUpdates = "ws"
	SubscriptionUpdates BrowserUpdates = "graphql"
)

func HTTPHandler(resolver *Resolver, updates *SessionUpdates, logger *slog.Logger, provider trace.TracerProvider, mode BrowserUpdates) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/graphql", GraphQLHandler(resolver, logger, provider))
	if mode == SubscriptionUpdates {
		mux.Handle("GET /graphql", subscriptionGraphQLHandler(resolver, updates))
	} else {
		mux.Handle("/ws", updates)
	}
	mux.HandleFunc("GET /live-config.mjs", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/javascript")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = fmt.Fprintf(w, "export const liveTransport = %q;\n", mode)
	})
	mux.Handle("/", BrowserHandler())

	return mux
}
