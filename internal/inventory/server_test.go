package inventory_test

import (
	"context"
	"net"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"example.com/seat-reservation/internal/inventory"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

func newClient(t *testing.T) inventoryv1.SeatInventoryServiceClient {
	t.Helper()
	return newClientForServer(t, inventory.NewServer("demo", []string{"A11", "A12"}))
}

func newClientForServer(t *testing.T, service inventoryv1.SeatInventoryServiceServer) inventoryv1.SeatInventoryServiceClient {
	t.Helper()

	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	inventoryv1.RegisterSeatInventoryServiceServer(server, service)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})

	conn, err := grpc.NewClient("passthrough:///inventory",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return inventoryv1.NewSeatInventoryServiceClient(conn)
}

func TestConcurrentHold(t *testing.T) {
	client := newClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	list := &inventoryv1.ListSeatsRequest{SessionId: "demo"}
	before, err := client.ListSeats(ctx, list)
	if err != nil {
		t.Fatal(err)
	}
	assertSeatMap(t, before, inventoryv1.SeatState_SEAT_STATE_AVAILABLE)

	type result struct {
		response *inventoryv1.HoldSeatResponse
		err      error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for range 2 {
		go func() {
			<-start
			res, err := client.HoldSeat(ctx, &inventoryv1.HoldSeatRequest{
				SessionId: "demo",
				SeatId:    "A12",
			})
			results <- result{response: res, err: err}
		}()
	}
	close(start)

	var wins, conflicts int
	for range 2 {
		got := <-results
		switch status.Code(got.err) {
		case codes.OK:
			wins++
			seat := got.response.GetSeat()
			if seat.GetSeatId() != "A12" || seat.GetState() != inventoryv1.SeatState_SEAT_STATE_HELD {
				t.Errorf("winning hold returned %v; want A12 held", seat)
			}
		case codes.FailedPrecondition:
			conflicts++
		default:
			t.Errorf("unexpected hold error: %v", got.err)
		}
	}
	if wins != 1 || conflicts != 1 {
		t.Fatalf("got %d wins and %d conflicts, want one of each", wins, conflicts)
	}

	after, err := client.ListSeats(ctx, list)
	if err != nil {
		t.Fatal(err)
	}
	assertSeatMap(t, after, inventoryv1.SeatState_SEAT_STATE_HELD)
}

func assertSeatMap(t *testing.T, res *inventoryv1.ListSeatsResponse, wantA12 inventoryv1.SeatState) {
	t.Helper()
	seats := res.GetSeats()
	if len(seats) != 2 ||
		seats[0].GetSeatId() != "A11" || seats[0].GetState() != inventoryv1.SeatState_SEAT_STATE_AVAILABLE ||
		seats[1].GetSeatId() != "A12" || seats[1].GetState() != wantA12 {
		t.Fatalf("got seats %v; want A11 available and A12 %s", seats, wantA12)
	}
}

func TestHoldSeatReplaysSuccess(t *testing.T) {
	client := newClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	req := &inventoryv1.HoldSeatRequest{SessionId: "demo", SeatId: "A12", OperationId: "hold-1"}
	first, err := client.HoldSeat(ctx, req)
	if err != nil {
		t.Fatalf("first hold: %v", err)
	}
	if seat := first.GetSeat(); seat.GetSeatId() != "A12" || seat.GetState() != inventoryv1.SeatState_SEAT_STATE_HELD {
		t.Fatalf("first hold returned %v; want A12 held", seat)
	}

	replay, err := client.HoldSeat(ctx, req)
	if err != nil {
		t.Fatalf("replayed hold: %v", err)
	}
	if !proto.Equal(first, replay) {
		t.Fatalf("replayed hold = %v; want %v", replay, first)
	}

	_, err = client.HoldSeat(ctx, &inventoryv1.HoldSeatRequest{
		SessionId: "demo", SeatId: "A11", OperationId: "hold-1",
	})
	if got := status.Code(err); got != codes.InvalidArgument {
		t.Fatalf("reusing the operation ID for A11 returned %s; want InvalidArgument", got)
	}
	seats, err := client.ListSeats(ctx, &inventoryv1.ListSeatsRequest{SessionId: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	assertSeatMap(t, seats, inventoryv1.SeatState_SEAT_STATE_HELD)
}

func TestHoldSeatReplaysConflict(t *testing.T) {
	client := newClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	_, err := client.HoldSeat(ctx, &inventoryv1.HoldSeatRequest{
		SessionId: "demo", SeatId: "A12", OperationId: "hold-1",
	})
	if err != nil {
		t.Fatalf("first hold: %v", err)
	}

	conflicting := &inventoryv1.HoldSeatRequest{SessionId: "demo", SeatId: "A12", OperationId: "hold-2"}
	for attempt := 1; attempt <= 2; attempt++ {
		_, err := client.HoldSeat(ctx, conflicting)
		if got := status.Code(err); got != codes.FailedPrecondition {
			t.Fatalf("conflicting attempt %d returned %s; want FailedPrecondition", attempt, got)
		}
	}

	// Even a failed hold binds the operation ID to the original seat.
	_, err = client.HoldSeat(ctx, &inventoryv1.HoldSeatRequest{
		SessionId: "demo", SeatId: "A11", OperationId: "hold-2",
	})
	if got := status.Code(err); got != codes.InvalidArgument {
		t.Fatalf("reusing the conflicting operation ID for A11 returned %s; want InvalidArgument", got)
	}
}

func TestHoldSeatErrors(t *testing.T) {
	client := newClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	for _, tt := range []struct {
		name, sessionID, seatID string
		want                    codes.Code
	}{
		{"missing session", "", "A12", codes.InvalidArgument},
		{"unknown session", "other", "A12", codes.NotFound},
		{"missing seat", "demo", "", codes.InvalidArgument},
		{"unknown seat", "demo", "Z99", codes.NotFound},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := client.HoldSeat(ctx, &inventoryv1.HoldSeatRequest{
				SessionId: tt.sessionID,
				SeatId:    tt.seatID,
			})
			if got := status.Code(err); got != tt.want {
				t.Errorf("got %s, want %s (error: %v)", got, tt.want, err)
			}
		})
	}
}
