package main

import (
	"flag"
	"log"
	"net"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/lifecycle"
	"example.com/seat-reservation/internal/reservation"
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

	listener, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		log.Fatal(err)
	}

	server := grpc.NewServer(grpc.StreamInterceptor(lifecycle.CancelStreams(shutdown)))
	reservationv1.RegisterReservationServiceServer(server, reservation.NewServer(inventoryv1.NewSeatInventoryServiceClient(conn)))

	log.Printf("reservation gRPC server listening on %s", listener.Addr())
	if err := lifecycle.ServeGRPC(shutdown, server, listener, lifecycle.DrainTimeout); err != nil {
		log.Fatal(err)
	}
}
