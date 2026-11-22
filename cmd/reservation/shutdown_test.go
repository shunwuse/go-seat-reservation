package main

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"example.com/seat-reservation/internal/lifecycle"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/test/bufconn"
)

func TestReservationDrainBudgetBoundsUnresponsiveHandler(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	shutdown, stop := context.WithCancel(ctx)
	defer stop()
	entered, release := make(chan struct{}), make(chan struct{})
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		close(entered)
		<-release // Deliberately ignore context cancellation until the test releases the handler.

		return handler(ctx, req)
	}))
	healthv1.RegisterHealthServer(server, health.NewServer())
	listener := bufconn.Listen(1024 * 1024)
	t.Cleanup(server.Stop)
	defer close(release)

	const budget = 40 * time.Millisecond
	served := make(chan error, 1)
	go func() { served <- lifecycle.ServeGRPC(shutdown, server, listener, budget) }()
	conn, err := grpc.NewClient("passthrough:///reservation-drain",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := healthv1.NewHealthClient(conn)
	go func() { _, _ = client.Check(ctx, &healthv1.HealthCheckRequest{}) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("unary RPC did not enter the handler")
	}
	started := time.Now()
	stop()
	select {
	case err := <-served:
		if err == nil || !strings.Contains(err.Error(), "drain exceeded") || time.Since(started) < budget {
			t.Fatalf("expected the explicit drain deadline to end shutdown, got %v", err)
		}
	case <-ctx.Done():
		t.Fatal("shutdown stalled on the unresponsive handler")
	}
}
