package main

import (
	"context"
	"flag"
	"log"
	"log/slog"
	"net"
	"os"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/lifecycle"
	"example.com/seat-reservation/internal/requestlog"
	"example.com/seat-reservation/internal/reservation"
	"example.com/seat-reservation/internal/telemetry"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	listenAddr := flag.String("listen-addr", "127.0.0.1:50052", "reservation gRPC listen address")
	inventoryAddr := flag.String("inventory-addr", "127.0.0.1:50051", "inventory gRPC target")
	flag.Parse()

	shutdown, stopSignals := lifecycle.ShutdownSignal()
	defer stopSignals()

	logger := requestlog.NewLogger(os.Stdout, "reservation")
	slog.SetDefault(logger)

	provider, closeTracing, err := telemetry.OpenTracing(context.Background(), "reservation")
	if err != nil {
		log.Fatal(err)
	}
	defer closeTracing()

	conn, err := grpc.NewClient(*inventoryAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(requestlog.UnaryClient),
		telemetry.TraceClient(provider, inventoryv1.SeatInventoryService_HoldSeat_FullMethodName),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	inventoryClient := inventoryv1.NewSeatInventoryServiceClient(conn)
	var service *reservation.Server
	if dsn := os.Getenv("RESERVATION_DSN"); dsn == "" {
		service = reservation.NewServer(inventoryClient)
	} else {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			cancel()
			log.Fatal("invalid RESERVATION_DSN")
		}
		defer pool.Close()

		err = pool.Ping(ctx)
		cancel()
		if err != nil {
			log.Fatalf("connect to reservation storage: %v", err)
		}

		service = reservation.NewPostgresServer(inventoryClient, pool)

		recoveryCtx, cancelRecovery := context.WithTimeout(context.Background(), 5*time.Second)
		err = service.RecoverPendingHolds(recoveryCtx)
		cancelRecovery()
		if err != nil {
			log.Printf("recover pending holds: %v", err)
		}
	}

	listener, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		log.Fatal(err)
	}

	server := grpc.NewServer(
		grpc.StreamInterceptor(lifecycle.CancelStreams(shutdown)),
		grpc.UnaryInterceptor(requestlog.UnaryServer(logger)),
		telemetry.TraceServer(provider, reservationv1.ReservationService_CreateReservation_FullMethodName),
	)
	reservationv1.RegisterReservationServiceServer(server, service)

	workerCtx, stopWorker := context.WithCancel(context.Background())
	defer stopWorker()
	go service.RunWaitlist(workerCtx)

	log.Printf("reservation gRPC server listening on %s", listener.Addr())
	if err := lifecycle.ServeGRPC(shutdown, server, listener, lifecycle.DrainTimeout); err != nil {
		log.Fatal(err)
	}
}
