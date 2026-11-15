package reservation_test

import (
	"context"
	"net"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/inventory"
	"example.com/seat-reservation/internal/reservation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

func TestReservationLifecycle(t *testing.T) {
	client, seats := newClients(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	created, err := client.CreateReservation(ctx, &reservationv1.CreateReservationRequest{
		SessionId: "demo", SeatId: "A12", CustomerId: "alice",
	})
	if err != nil {
		t.Fatalf("create reservation: %v", err)
	}
	held := created.GetReservation()
	if held.GetReservationId() == "" || held.GetSessionId() != "demo" || held.GetSeatId() != "A12" ||
		held.GetCustomerId() != "alice" || held.GetState() != reservationv1.ReservationState_RESERVATION_STATE_HELD || !held.GetExpiresAt().IsValid() {
		t.Fatalf("unexpected reservation: %v", held)
	}
	assertSeatState(t, ctx, seats, inventoryv1.SeatState_SEAT_STATE_HELD)

	get := &reservationv1.GetReservationRequest{ReservationId: held.GetReservationId(), CustomerId: "alice"}
	stored, err := client.GetReservation(ctx, get)
	if err != nil || !proto.Equal(stored.GetReservation(), held) {
		t.Fatalf("read after create: got (%v, %v); want %v", stored, err, held)
	}

	confirmed, err := client.ConfirmReservation(ctx, &reservationv1.ConfirmReservationRequest{
		ReservationId: held.GetReservationId(), CustomerId: "alice",
	})
	if err != nil {
		t.Fatalf("confirm reservation: %v", err)
	}
	want := proto.CloneOf(held)
	want.State = reservationv1.ReservationState_RESERVATION_STATE_CONFIRMED
	if !proto.Equal(confirmed.GetReservation(), want) {
		t.Fatalf("confirm returned %v; want %v", confirmed.GetReservation(), want)
	}

	stored, err = client.GetReservation(ctx, get)
	if err != nil || !proto.Equal(stored.GetReservation(), want) {
		t.Fatalf("read after confirm: got (%v, %v); want %v", stored, err, want)
	}
	assertSeatState(t, ctx, seats, inventoryv1.SeatState_SEAT_STATE_BOOKED)
}

func TestReservationRejectsSeatConflictAndOtherCustomer(t *testing.T) {
	client, seats := newClients(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	created, err := client.CreateReservation(ctx, &reservationv1.CreateReservationRequest{
		SessionId: "demo", SeatId: "A12", CustomerId: "alice",
	})
	if err != nil {
		t.Fatalf("create Alice's reservation: %v", err)
	}
	id := created.GetReservation().GetReservationId()

	_, err = client.CreateReservation(ctx, &reservationv1.CreateReservationRequest{
		SessionId: "demo", SeatId: "A12", CustomerId: "bob",
	})
	if got := status.Code(err); got != codes.FailedPrecondition {
		t.Fatalf("second reservation got %s; want FailedPrecondition", got)
	}
	_, err = client.GetReservation(ctx, &reservationv1.GetReservationRequest{ReservationId: id, CustomerId: "bob"})
	if got := status.Code(err); got != codes.NotFound {
		t.Fatalf("reading as Bob got %s; want NotFound", got)
	}
	_, err = client.ConfirmReservation(ctx, &reservationv1.ConfirmReservationRequest{ReservationId: id, CustomerId: "bob"})
	if got := status.Code(err); got != codes.NotFound {
		t.Fatalf("confirming as Bob got %s; want NotFound", got)
	}
	assertSeatState(t, ctx, seats, inventoryv1.SeatState_SEAT_STATE_HELD)
}

func assertSeatState(t *testing.T, ctx context.Context, client inventoryv1.SeatInventoryServiceClient, want inventoryv1.SeatState) {
	t.Helper()
	res, err := client.ListSeats(ctx, &inventoryv1.ListSeatsRequest{SessionId: "demo"})
	if err != nil {
		t.Fatalf("list inventory: %v", err)
	}
	if seats := res.GetSeats(); len(seats) != 1 || seats[0].GetSeatId() != "A12" || seats[0].GetState() != want {
		t.Fatalf("inventory returned %v; want A12 in state %s", seats, want)
	}
}

func newClients(t *testing.T) (reservationv1.ReservationServiceClient, inventoryv1.SeatInventoryServiceClient) {
	t.Helper()
	return newClientsForInventory(t, inventory.NewServer("demo", []string{"A12"}))
}

func newClientsForInventory(t *testing.T, service inventoryv1.SeatInventoryServiceServer) (reservationv1.ReservationServiceClient, inventoryv1.SeatInventoryServiceClient) {
	t.Helper()
	inventoryConn := newConn(t, func(server *grpc.Server) {
		inventoryv1.RegisterSeatInventoryServiceServer(server, service)
	})
	seats := inventoryv1.NewSeatInventoryServiceClient(inventoryConn)
	reservationConn := newConn(t, func(server *grpc.Server) {
		reservationv1.RegisterReservationServiceServer(server, reservation.NewServer(seats))
	})
	return reservationv1.NewReservationServiceClient(reservationConn), seats
}

func newConn(t *testing.T, register func(*grpc.Server)) *grpc.ClientConn {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	register(server)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})

	conn, err := grpc.NewClient("passthrough:///test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}
