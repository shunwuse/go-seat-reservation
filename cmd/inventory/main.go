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
	"example.com/seat-reservation/internal/sessioncatalog"
	"example.com/seat-reservation/internal/telemetry"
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

	provider, closeTracing, err := telemetry.OpenTracing(context.Background(), "inventory")
	if err != nil {
		log.Fatal(err)
	}
	defer closeTracing()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	var pool *pgxpool.Pool
	if dsn := os.Getenv("INVENTORY_DSN"); dsn != "" {
		var err error
		pool, err = pgxpool.New(ctx, dsn)
		if err != nil {
			cancel()
			log.Fatal("invalid INVENTORY_DSN")
		}
		defer pool.Close()
	}

	service, err := openInventory(ctx, pool)
	cancel()
	if err != nil {
		log.Fatalf("initialize inventory storage: %v", err)
	}

	listener, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		log.Fatal(err)
	}

	server := grpc.NewServer(
		grpc.StreamInterceptor(lifecycle.CancelStreams(shutdown)),
		grpc.UnaryInterceptor(requestlog.UnaryServer(logger)),
		telemetry.TraceServer(provider, inventoryv1.SeatInventoryService_HoldSeat_FullMethodName),
	)
	inventoryv1.RegisterSeatInventoryServiceServer(server, service)

	workerCtx, stopWorkers := context.WithCancel(context.Background())
	defer stopWorkers()
	service.StartExpiryNotifications(workerCtx)
	if pool != nil {
		go service.RunPostgresInvalidations(workerCtx, pool.Config().ConnConfig)
	}

	log.Printf("inventory gRPC server listening on %s", listener.Addr())
	if err := lifecycle.ServeGRPC(shutdown, server, listener, lifecycle.DrainTimeout); err != nil {
		log.Fatal(err)
	}
}

func openInventory(ctx context.Context, pool *pgxpool.Pool) (*inventory.SessionServer, error) {
	catalog := sessioncatalog.All()
	seatIDs := demoSeatIDs()
	sessions := make([]*inventory.Server, 0, len(catalog))

	for _, entry := range catalog {
		if pool == nil {
			sessions = append(sessions, inventory.NewServer(entry.ID, seatIDs))
			continue
		}

		session, err := inventory.NewPostgresServer(ctx, pool, entry.ID, seatIDs)
		if err != nil {
			return nil, fmt.Errorf("initialize session %s: %w", entry.ID, err)
		}

		sessions = append(sessions, session)
	}

	return inventory.NewSessionServer(sessions...), nil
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
