package gateway_test

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/gateway"
	"example.com/seat-reservation/internal/inventory"
	"example.com/seat-reservation/internal/reservation"
	"github.com/coder/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRecoveredHoldInvalidatesAnAlreadyConnectedBrowser(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()

	seats := &lostHoldResponse{SeatInventoryServiceServer: inventory.NewServer("demo", []string{"A12"})}
	inventoryConn := tracedConn(t, grpc.EmptyServerOption{}, grpc.EmptyDialOption{}, func(server *grpc.Server) {
		inventoryv1.RegisterSeatInventoryServiceServer(server, seats)
	})
	inventoryClient := inventoryv1.NewSeatInventoryServiceClient(inventoryConn)
	bookings := reservation.NewServer(inventoryClient)
	reservationConn := tracedConn(t, grpc.EmptyServerOption{}, grpc.EmptyDialOption{}, func(server *grpc.Server) {
		reservationv1.RegisterReservationServiceServer(server, bookings)
	})
	reservationClient := reservationv1.NewReservationServiceClient(reservationConn)

	updates := gateway.NewSessionUpdates("demo")
	resolver := gateway.NewResolver(inventoryClient, reservationClient, updates.Notify)
	handler := gateway.GraphQLHandler(resolver, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	server := httptest.NewServer(updates)
	defer server.Close()
	url := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws?sessionId=demo"
	browser, _, err := websocket.Dial(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer browser.CloseNow()
	readUpdate := func() {
		t.Helper()

		_, payload, err := browser.Read(ctx)
		if err != nil || string(payload) != `{"type":"seatMapChanged"}` {
			t.Fatalf("browser did not receive an invalidation: %s, %v", payload, err)
		}
	}
	readUpdate()
	// Start only this stream to isolate recovery from Inventory notifications.
	updates.StartWatchingReservations(ctx, reservationClient)
	readUpdate()

	assertGraphError(t, handler, holdMutation, "SERVICE_UNAVAILABLE", "reservation service temporarily unavailable")
	const query = `query { session(id:"demo", customerId:"alice") { seats { state } reservations { id state } } }`
	snapshot := func() (string, []string) {
		var data struct {
			Session struct {
				Seats        []struct{ State string }
				Reservations []struct{ ID, State string }
			}
		}
		graphRequest(t, handler, query, &data)
		if len(data.Session.Seats) != 1 {
			t.Fatalf("unexpected seat map: %+v", data)
		}

		var reservations []string
		for _, record := range data.Session.Reservations {
			reservations = append(reservations, record.State)
		}

		return data.Session.Seats[0].State, reservations
	}
	if seat, reservations := snapshot(); seat != "HELD" || len(reservations) != 0 {
		t.Fatalf("before recovery: %s, %v; want held seat with no personal reservation", seat, reservations)
	}
	if err := bookings.RecoverPendingHolds(ctx); err != nil {
		t.Fatal(err)
	}
	readUpdate()
	if seat, reservations := snapshot(); seat != "HELD" || len(reservations) != 1 || reservations[0] != "HELD" {
		t.Fatalf("after recovery: %s, %v; want held seat with one personal reservation", seat, reservations)
	}
}

type lostHoldResponse struct {
	inventoryv1.SeatInventoryServiceServer
}

func (s *lostHoldResponse) HoldSeat(ctx context.Context, request *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
	if _, err := s.SeatInventoryServiceServer.HoldSeat(ctx, request); err != nil {
		return nil, err
	}

	return nil, status.Error(codes.Unavailable, "injected lost response after commit")
}
