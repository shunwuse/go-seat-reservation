package main

import (
	"context"
	"flag"
	"log"
	"net"
	"net/http"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/gateway"
	"example.com/seat-reservation/internal/gateway/graph"
	"example.com/seat-reservation/internal/lifecycle"
	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/handler/transport"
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

	inventoryConn, err := grpc.NewClient(*inventoryAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer inventoryConn.Close()

	reservationConn, err := grpc.NewClient(*reservationAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal(err)
	}
	defer reservationConn.Close()

	inventoryClient := inventoryv1.NewSeatInventoryServiceClient(inventoryConn)
	resolver := gateway.NewResolver(
		inventoryClient,
		reservationv1.NewReservationServiceClient(reservationConn),
	)
	graphql := handler.New(graph.NewExecutableSchema(graph.Config{Resolvers: resolver}))
	graphql.AddTransport(transport.POST{})

	updates := gateway.NewSeatUpdates("demo")

	mux := http.NewServeMux()
	mux.Handle("/graphql", graphql)
	mux.Handle("/ws", updates)
	mux.Handle("/", gateway.BrowserHandler())

	var sockets gateway.BrowserSockets
	server := &http.Server{Handler: sockets.Track(mux), ReadHeaderTimeout: 5 * time.Second}

	listener, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		log.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go gateway.PollSeatUpdates(ctx, inventoryClient, updates)

	log.Printf("gateway HTTP server listening on %s", listener.Addr())

	if err := serveGateway(shutdown, server, listener, &sockets); err != nil {
		log.Fatal(err)
	}
}
