// Command benchmark-fixture serves the real browser and services with a test-only
// switch between the original polling policy and current gRPC streaming.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/gateway"
	"example.com/seat-reservation/internal/reservation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const sampleSession = "demo"
const sampleSeat = "A12"

func main() {
	mode := flag.String("mode", "stream", "update source: poll or stream")
	flag.Parse()
	if *mode != "poll" && *mode != "stream" {
		log.Fatal("invalid update source")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	inventory := &inventoryFixture{}
	if _, err := inventory.start(ctx, "127.0.0.1:0"); err != nil {
		log.Fatal(err)
	}
	defer inventory.stop()

	var reads atomic.Uint64
	countReads := grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if method == inventoryv1.SeatInventoryService_ListSeats_FullMethodName {
			reads.Add(1)
		}

		return invoke(ctx, method, req, reply, cc, opts...)
	})
	gatewayConn := dial(inventory.address, countReads)
	defer gatewayConn.Close()
	actorConn := dial(inventory.address)
	defer actorConn.Close()
	inventoryClient := inventoryv1.NewSeatInventoryServiceClient(gatewayConn)
	actor := inventoryv1.NewSeatInventoryServiceClient(actorConn)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()
	reservationServer := grpc.NewServer()
	reservationv1.RegisterReservationServiceServer(reservationServer, reservation.NewServer(actor))
	go reservationServer.Serve(listener)
	defer reservationServer.Stop()

	reservationConn := dial(listener.Addr().String())
	defer reservationConn.Close()
	reservationClient := reservationv1.NewReservationServiceClient(reservationConn)

	sessions := []string{sampleSession, "evening"}
	updates := gateway.NewSessionUpdates(sessions...)
	if *mode == "poll" {
		for _, session := range sessions {
			go poll(ctx, inventoryClient, session, updates.Notify)
		}
	} else {
		updates.StartWatching(ctx, inventoryClient)
	}
	updates.StartWatchingReservations(ctx, reservationClient)
	resolver := gateway.NewResolver(inventoryClient, reservationClient, updates.Notify)

	mux := http.NewServeMux()
	mux.Handle("/graphql", gateway.GraphQLHandler(resolver, slog.New(slog.NewTextHandler(io.Discard, nil)), nil))
	mux.Handle("/ws", updates)
	mux.Handle("/", gateway.BrowserHandler())
	mux.HandleFunc("GET /bench/reads", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, reads.Load())
	})
	mux.HandleFunc("POST /bench/hold", func(w http.ResponseWriter, r *http.Request) {
		res, err := actor.HoldSeat(r.Context(), &inventoryv1.HoldSeatRequest{SessionId: sampleSession, SeatId: sampleSeat})
		if err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}

		writeJSON(w, res.GetHoldId())
	})
	mux.HandleFunc("POST /bench/release", func(w http.ResponseWriter, r *http.Request) {
		if _, err := actor.ReleaseHold(r.Context(), &inventoryv1.ReleaseHoldRequest{
			SessionId: sampleSession, SeatId: sampleSeat, HoldId: r.URL.Query().Get("hold"),
		}); err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}

		w.WriteHeader(http.StatusNoContent)
	})
	var restartMu sync.Mutex
	mux.HandleFunc("POST /bench/restart", func(w http.ResponseWriter, _ *http.Request) {
		restartMu.Lock()
		defer restartMu.Unlock()

		inventory.stop()
		time.Sleep(1250 * time.Millisecond)
		ready, err := inventory.start(ctx, inventory.address)
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}

		writeJSON(w, ready.UnixMilli())
	})

	httpListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("http://%s\n", httpListener.Addr())
	log.Fatal((&http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}).Serve(httpListener))
}

func dial(address string, opts ...grpc.DialOption) *grpc.ClientConn {
	opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	conn, err := grpc.NewClient(address, opts...)
	if err != nil {
		log.Fatal(err)
	}

	return conn
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}
