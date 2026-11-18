package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net"
	"os"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"example.com/seat-reservation/internal/inventory"
	"example.com/seat-reservation/internal/lifecycle"
	"example.com/seat-reservation/internal/requestlog"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
)

func main() {
	listenAddr := flag.String("listen-addr", "127.0.0.1:50051", "inventory gRPC listen address")
	flag.Parse()

	shutdown, stopSignals := lifecycle.ShutdownSignal()
	defer stopSignals()

	logger := requestlog.NewLogger(os.Stdout, "inventory")
	slog.SetDefault(logger)

	const sessionID = "demo"

	seatIDs := demoSeatIDs()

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

	listener, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		log.Fatal(err)
	}

	server := grpc.NewServer(grpc.StreamInterceptor(lifecycle.CancelStreams(shutdown)), grpc.UnaryInterceptor(requestlog.UnaryServer(
		logger, inventoryv1.SeatInventoryService_ListSeats_FullMethodName,
	)))
	inventoryv1.RegisterSeatInventoryServiceServer(server, service)

	log.Printf("inventory gRPC server listening on %s", listener.Addr())
	if err := lifecycle.ServeGRPC(shutdown, server, listener, lifecycle.DrainTimeout); err != nil {
		log.Fatal(err)
	}
}

func demoSeatIDs() []string {
	const rows = "ABCDEF"
	const firstSeat = 11
	const seatsPerRow = 8

	ids := make([]string, 0, len(rows)*seatsPerRow)
	for _, row := range rows {
		for seat := firstSeat; seat < firstSeat+seatsPerRow; seat++ {
			ids = append(ids, fmt.Sprintf("%c%d", row, seat))
		}
	}

	return ids
}
