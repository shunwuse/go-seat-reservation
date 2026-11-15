package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
)

const DrainTimeout = 3 * time.Second

func ShutdownSignal() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

// Inbound streams are long-lived watches. End them on shutdown without
// canceling in-flight unary RPCs or the outgoing connections they still need.
func CancelStreams(shutdown context.Context) grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx, cancel := context.WithCancel(stream.Context())
		stop := context.AfterFunc(shutdown, cancel)
		defer stop()
		defer cancel()

		return handler(srv, shutdownStream{ServerStream: stream, ctx: ctx})
	}
}

type shutdownStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s shutdownStream) Context() context.Context {
	return s.ctx
}

func ServeGRPC(shutdown context.Context, server *grpc.Server, listener net.Listener, budget time.Duration) error {
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()

	select {
	case err := <-served:
		return err
	case <-shutdown.Done():
	}

	drained := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(drained)
	}()
	timer := time.NewTimer(budget)
	defer timer.Stop()

	select {
	case <-drained:
		err := <-served
		if errors.Is(err, grpc.ErrServerStopped) {
			return nil // The signal arrived before Serve took ownership of the listener.
		}

		return err
	case <-timer.C:
		// main exits on this error rather than waiting for an unresponsive
		// handler or its database connection during further cleanup.
		return fmt.Errorf("gRPC drain exceeded %s", budget)
	}
}
