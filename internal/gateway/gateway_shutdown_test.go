//go:build unix

package gateway_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/inventory"
	"example.com/seat-reservation/internal/reservation"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestGatewaySIGTERMDrainsPOSTAndClosesOnlyItsSockets(t *testing.T) {
	binary := buildShutdownBinary(t, "gateway")
	for _, mode := range []string{"ws", "graphql"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			seats := inventory.NewServer("demo", []string{"A12", "A13"})
			inventoryTarget := shutdownInventoryServer(t, seats)
			stock, err := grpc.NewClient(inventoryTarget, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer stock.Close()
			gate := &gatewayHoldGate{
				ReservationServiceServer: reservation.NewServer(inventoryv1.NewSeatInventoryServiceClient(stock)),
				committed:                make(chan *reservationv1.Reservation, 1),
				unblock:                  make(chan struct{}),
			}
			bookingTarget := shutdownGRPCServer(t, func(server *grpc.Server) {
				reservationv1.RegisterReservationServiceServer(server, gate)
			})
			start := func() *shutdownProcess {
				return startShutdownProcess(t, ctx, binary, "gateway HTTP server listening on ", []string{"BROWSER_UPDATES_TRANSPORT=" + mode},
					"-inventory-addr", inventoryTarget, "-reservation-addr", bookingTarget)
			}
			victim, survivor := start(), start()
			oldSocket := dialGatewayShutdownSocket(t, ctx, victim.address, mode)
			healthySocket := dialGatewayShutdownSocket(t, ctx, survivor.address, mode)

			request := cancellationGraphRequest(t, ctx, "http://"+victim.address, holdMutation)
			type response struct {
				value *http.Response
				err   error
			}
			result := make(chan response, 1)
			go func() {
				res, err := http.DefaultClient.Do(request)
				result <- response{res, err}
			}()
			original := receiveCancellationSignal(t, ctx, "Reservation committing the gated Hold", gate.committed)
			if err := victim.cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			waitShutdownListener(t, ctx, victim.address)
			// The upgraded connection must close while the separate POST can still complete.
			watchCtx, stop := context.WithTimeout(ctx, time.Second)
			for {
				if _, _, err = oldSocket.Read(watchCtx); err != nil {
					break
				}
			}
			stop()
			if errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("victim WebSocket did not close while the POST was draining")
			}
			close(gate.unblock)
			res := receiveCancellationSignal(t, ctx, "original GraphQL POST response", result)
			if res.err != nil || res.value.StatusCode != http.StatusOK {
				t.Fatalf("original POST interrupted: %v, %v", res.value, res.err)
			}
			defer res.value.Body.Close()
			var envelope struct {
				Data   struct{ HoldSeat struct{ ID, State string } }
				Errors []json.RawMessage
			}
			if err := json.NewDecoder(res.value.Body).Decode(&envelope); err != nil || len(envelope.Errors) != 0 || envelope.Data.HoldSeat.ID != original.GetReservationId() || envelope.Data.HoldSeat.State != "HELD" {
				t.Fatalf("original POST did not return its Hold: %+v, %v", envelope, err)
			}
			select {
			case <-victim.done:
				if victim.err != nil {
					t.Fatalf("victim did not exit cleanly: %v", victim.err)
				}
			case <-ctx.Done():
				t.Fatal("gateway did not exit after the POST completed")
			}
			if _, err := seats.HoldSeat(ctx, &inventoryv1.HoldSeatRequest{SessionId: "demo", SeatId: "A13", OperationId: "survivor-probe"}); err != nil {
				t.Fatal(err)
			}
			readGatewayShutdownUpdate(t, ctx, healthySocket, mode, "change on original survivor socket")
			dialGatewayShutdownSocket(t, ctx, survivor.address, mode) // A replacement socket gets an initial resync.
			const query = `query { session(id:"demo", customerId:"alice") { reservations { id state } } }`
			read := cancellationGraphRequest(t, ctx, "http://"+survivor.address, query)
			view, err := http.DefaultClient.Do(read)
			if err != nil {
				t.Fatal(err)
			}
			defer view.Body.Close()
			var snapshot struct {
				Data struct {
					Session struct{ Reservations []struct{ ID, State string } }
				}
				Errors []json.RawMessage
			}
			if err := json.NewDecoder(view.Body).Decode(&snapshot); err != nil || view.StatusCode != http.StatusOK || len(snapshot.Errors) != 0 {
				t.Fatalf("replacement snapshot failed: %+v, %v", snapshot, err)
			}
			bookings := snapshot.Data.Session.Reservations
			if len(bookings) != 1 || bookings[0].ID != original.GetReservationId() || bookings[0].State != "HELD" || gate.calls.Load() != 1 {
				t.Fatalf("replacement snapshot lost or duplicated the original Hold: %+v (%d calls)", bookings, gate.calls.Load())
			}
		})
	}
}

type gatewayHoldGate struct {
	reservationv1.ReservationServiceServer
	calls     atomic.Int32
	committed chan *reservationv1.Reservation
	unblock   chan struct{}
}

func (s *gatewayHoldGate) CreateReservation(ctx context.Context, request *reservationv1.CreateReservationRequest) (*reservationv1.CreateReservationResponse, error) {
	first := s.calls.Add(1) == 1
	response, err := s.ReservationServiceServer.CreateReservation(ctx, request)
	if first && err == nil {
		s.committed <- response.GetReservation()
		select {
		case <-s.unblock:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}

	return response, err
}

func dialGatewayShutdownSocket(t *testing.T, ctx context.Context, address, mode string) *websocket.Conn {
	t.Helper()

	path := "/ws?sessionId=demo"
	options := &websocket.DialOptions{}
	if mode == "graphql" {
		path = "/graphql"
		options.Subprotocols = []string{"graphql-transport-ws"}
	}
	conn, _, err := websocket.Dial(ctx, "ws://"+address+path, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })
	if mode == "graphql" {
		if err := wsjson.Write(ctx, conn, map[string]string{"type": "connection_init"}); err != nil {
			t.Fatal(err)
		}
		readGatewayShutdownFrame(t, ctx, conn, "connection_ack", "subscription initialization")
		if err := wsjson.Write(ctx, conn, map[string]any{"id": "probe", "type": "subscribe", "payload": map[string]string{
			"query": `subscription { seatChanges(sessionId:"demo") { sessionId } }`,
		}}); err != nil {
			t.Fatal(err)
		}
	}
	readGatewayShutdownUpdate(t, ctx, conn, mode, "initial invalidation")

	return conn
}

func readGatewayShutdownUpdate(t *testing.T, ctx context.Context, conn *websocket.Conn, mode, reason string) {
	t.Helper()

	want := "seatMapChanged"
	if mode == "graphql" {
		want = "next"
	}
	readGatewayShutdownFrame(t, ctx, conn, want, reason)
}

func readGatewayShutdownFrame(t *testing.T, ctx context.Context, conn *websocket.Conn, want, reason string) {
	t.Helper()

	var frame struct{ Type string }
	if err := wsjson.Read(ctx, conn, &frame); err != nil || frame.Type != want {
		t.Fatalf("%s: got %q, want %q (%v)", reason, frame.Type, want, err)
	}
}
