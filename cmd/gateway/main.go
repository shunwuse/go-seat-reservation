package main

import (
	"context"
	"flag"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/gateway"
	"example.com/seat-reservation/internal/lifecycle"
	"example.com/seat-reservation/internal/requestlog"
	"example.com/seat-reservation/internal/sessioncatalog"
	"example.com/seat-reservation/internal/telemetry"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	listenAddr := flag.String("listen-addr", "127.0.0.1:8080", "gateway HTTP listen address")
	inventoryAddr := flag.String("inventory-addr", "127.0.0.1:50051", "inventory gRPC target")
	reservationAddr := flag.String("reservation-addr", "127.0.0.1:50052", "reservation gRPC target")
	flag.Parse()

	shutdown, stopSignals := lifecycle.ShutdownSignal()
	defer stopSignals()

	mode := gateway.BrowserUpdates(os.Getenv("BROWSER_UPDATES_TRANSPORT"))
	if mode == "" {
		mode = gateway.SocketUpdates
	}
	if mode != gateway.SocketUpdates && mode != gateway.SubscriptionUpdates {
		log.Fatal("BROWSER_UPDATES_TRANSPORT must be ws or graphql")
	}

	logger := requestlog.NewLogger(os.Stdout, "gateway")
	slog.SetDefault(logger)

	provider, closeTracing, err := telemetry.OpenTracing(context.Background(), "gateway")
	if err != nil {
		log.Fatal(err)
	}
	defer closeTracing()

	inventoryConn, err := grpc.NewClient(*inventoryAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(requestlog.UnaryClient),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer inventoryConn.Close()

	reservationConn, err := grpc.NewClient(*reservationAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(requestlog.UnaryClient),
		telemetry.TraceClient(provider, reservationv1.ReservationService_CreateReservation_FullMethodName),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer reservationConn.Close()

	inventoryClient := inventoryv1.NewSeatInventoryServiceClient(inventoryConn)
	catalog := sessioncatalog.All()
	sessionIDs := make([]string, 0, len(catalog))
	for _, session := range catalog {
		sessionIDs = append(sessionIDs, session.ID)
	}
	updates := gateway.NewSessionUpdates(sessionIDs...)
	reservationClient := reservationv1.NewReservationServiceClient(reservationConn)
	resolver := gateway.NewResolver(inventoryClient, reservationClient, updates.Notify)

	handler := gateway.HTTPHandler(resolver, updates, logger, provider, mode)
	var sockets gateway.BrowserSockets
	server := &http.Server{Handler: sockets.Track(handler), ReadHeaderTimeout: 5 * time.Second}

	listener, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		log.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	updates.StartWatching(ctx, inventoryClient)
	updates.StartWatchingReservations(ctx, reservationClient)

	log.Printf("gateway HTTP server listening on %s", listener.Addr())

	if err := serveGateway(shutdown, server, listener, &sockets); err != nil {
		log.Fatal(err)
	}
}
