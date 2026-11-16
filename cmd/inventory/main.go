package main

import (
	"context"
	"log"
	"net"
	"os"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"example.com/seat-reservation/internal/inventory"
	"example.com/seat-reservation/internal/lifecycle"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
)

func main() {
	shutdown, stopSignals := lifecycle.ShutdownSignal()
	defer stopSignals()

	const sessionID = "demo"
	seatIDs := []string{"A11", "A12", "A13"}

	var service *inventory.Server
	if dsn := os.Getenv("INVENTORY_DSN"); dsn == "" {
		service = inventory.NewServer(sessionID, seatIDs)
	} else {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			cancel()
			log.Fatal("invalid INVENTORY_DSN")
		}
		defer pool.Close()

		service, err = inventory.NewPostgresServer(ctx, pool, sessionID, seatIDs)
		cancel()
		if err != nil {
			log.Fatalf("initialize inventory storage: %v", err)
		}
	}

	listener, err := net.Listen("tcp", "127.0.0.1:50051")
	if err != nil {
		log.Fatal(err)
	}

	server := grpc.NewServer(grpc.StreamInterceptor(lifecycle.CancelStreams(shutdown)))
	inventoryv1.RegisterSeatInventoryServiceServer(server, service)

	log.Printf("inventory gRPC server listening on %s", listener.Addr())
	if err := lifecycle.ServeGRPC(shutdown, server, listener, lifecycle.DrainTimeout); err != nil {
		log.Fatal(err)
	}
}
