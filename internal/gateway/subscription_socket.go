package gateway

import (
	"errors"
	"net/http"
	"time"

	"github.com/99designs/gqlgen/graphql/handler/transport"
)

// gqlgen's coder adapter writes with a background context. Close just this
// socket if the peer prevents a write from finishing, so gqlgen can cancel
// its operations and the peer can reconnect and fetch a fresh snapshot.
type subscriptionSocket struct {
	transport.CoderWebsocketImplementation
}

func (s subscriptionSocket) Accept(w http.ResponseWriter, r *http.Request, options transport.WebsocketAcceptOptions) (transport.WebsocketConn, error) {
	conn, err := s.CoderWebsocketImplementation.Accept(w, r, options)
	if err != nil {
		return nil, err
	}
	limited, ok := conn.(subscriptionReadControls)
	if !ok {
		_ = conn.Close()
		return nil, errors.New("subscription socket requires read limits and deadlines")
	}

	return subscriptionWriteTimeout{limited}, nil
}

// Keep gqlgen's optional payload limits and missed-pong deadlines intact.
type subscriptionReadControls interface {
	transport.WebsocketConn
	transport.WebsocketReadLimiter
	transport.WebsocketReadDeadliner
}

type subscriptionWriteTimeout struct {
	subscriptionReadControls
}

func (c subscriptionWriteTimeout) WriteJSON(value any) error {
	timer := time.AfterFunc(browserUpdateWriteTimeout, func() { _ = c.Close() })
	defer timer.Stop()

	return c.subscriptionReadControls.WriteJSON(value)
}
