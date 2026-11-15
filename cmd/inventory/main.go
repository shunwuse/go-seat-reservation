package main

import (
	"log"
	"net"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"example.com/seat-reservation/internal/inventory"
	"example.com/seat-reservation/internal/lifecycle"
	"google.golang.org/grpc"
)

func main() {
	shutdown, stopSignals := lifecycle.ShutdownSignal()
	defer stopSignals()

	listener, err := net.Listen("tcp", "127.0.0.1:50051")
	if err != nil {
		log.Fatal(err)
	}

	server := grpc.NewServer(grpc.StreamInterceptor(lifecycle.CancelStreams(shutdown)))
	inventoryv1.RegisterSeatInventoryServiceServer(server, inventory.NewServer("demo", []string{"A11", "A12", "A13"}))

	log.Printf("inventory gRPC server listening on %s", listener.Addr())
	if err := lifecycle.ServeGRPC(shutdown, server, listener, lifecycle.DrainTimeout); err != nil {
		log.Fatal(err)
	}
}
