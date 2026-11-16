package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/lifecycle"
	"example.com/seat-reservation/internal/reservation"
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

	conn, err := grpc.NewClient(*inventoryAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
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

	server := grpc.NewServer(grpc.StreamInterceptor(lifecycle.CancelStreams(shutdown)))
	reservationv1.RegisterReservationServiceServer(server, service)

	log.Printf("reservation gRPC server listening on %s", listener.Addr())
	if err := lifecycle.ServeGRPC(shutdown, server, listener, lifecycle.DrainTimeout); err != nil {
		log.Fatal(err)
	}
}
