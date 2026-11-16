package main

import (
	"context"
	"errors"
	"net"
	"net/http"

	"example.com/seat-reservation/internal/gateway"
	"example.com/seat-reservation/internal/lifecycle"
)

func serveGateway(shutdown context.Context, server *http.Server, listener net.Listener, sockets *gateway.BrowserSockets) error {
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()

	select {
	case err := <-served:
		return err
	case <-shutdown.Done():
	}

	sockets.Close()
	drain, cancel := context.WithTimeout(context.Background(), lifecycle.DrainTimeout)
	defer cancel()
	if err := server.Shutdown(drain); err != nil {
		return err
	}

	err := <-served
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}

	return err
}
