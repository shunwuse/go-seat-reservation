package inventory_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"example.com/seat-reservation/internal/inventory"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func newClockedClient(t *testing.T, start time.Time) (inventoryv1.SeatInventoryServiceClient, func(time.Time)) {
	t.Helper()

	// The test advances the clock while gRPC handlers read it on other goroutines.
	var unixNanos atomic.Int64
	setTime := func(now time.Time) { unixNanos.Store(now.UnixNano()) }
	setTime(start)
	server := inventory.NewServerWithClock("demo", []string{"A11", "A12"}, func() time.Time {
		return time.Unix(0, unixNanos.Load()).UTC()
	})
	return newClientForServer(t, server), setTime
}

func TestConfirmSeatBeforeExpiry(t *testing.T) {
	start := time.Date(2030, time.January, 1, 12, 0, 0, 0, time.UTC)
	client, setTime := newClockedClient(t, start)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	hold := holdA12(t, ctx, client, "hold-1")
	expiresAt := hold.GetExpiresAt().AsTime()

	if want := start.Add(30 * time.Second); !expiresAt.Equal(want) {
		t.Fatalf("hold expires at %v; want %v", expiresAt, want)
	}

	// Leave A11 unconfirmed so ListSeats must independently notice its expiry.
	if _, err := client.HoldSeat(ctx, &inventoryv1.HoldSeatRequest{SessionId: "demo", SeatId: "A11"}); err != nil {
		t.Fatalf("holding A11: %v", err)
	}

	setTime(expiresAt.Add(-time.Nanosecond))
	req := &inventoryv1.ConfirmSeatRequest{SessionId: "demo", SeatId: "A12", HoldId: hold.GetHoldId()}
	booked, err := client.ConfirmSeat(ctx, req)
	if err != nil {
		t.Fatalf("confirming just before expiry: %v", err)
	}
	if seat := booked.GetSeat(); seat.GetSeatId() != "A12" || seat.GetState() != inventoryv1.SeatState_SEAT_STATE_BOOKED {
		t.Fatalf("confirm returned %v; want A12 booked", seat)
	}

	setTime(expiresAt.Add(time.Minute))
	seats, err := client.ListSeats(ctx, &inventoryv1.ListSeatsRequest{SessionId: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	assertSeatMap(t, seats, inventoryv1.SeatState_SEAT_STATE_BOOKED)

	replay, err := client.ConfirmSeat(ctx, req)
	if err != nil || !proto.Equal(booked, replay) {
		t.Fatalf("retrying confirmation after the original expiry got (%v, %v); want (%v, nil)", replay, err, booked)
	}
}

func TestConfirmSeatRejectsHoldAtExpiry(t *testing.T) {
	client, setTime := newClockedClient(t, time.Date(2030, time.January, 1, 12, 0, 0, 0, time.UTC))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	hold := holdA12(t, ctx, client, "hold-1")
	setTime(hold.GetExpiresAt().AsTime())

	_, err := client.ConfirmSeat(ctx, &inventoryv1.ConfirmSeatRequest{
		SessionId: "demo", SeatId: "A12", HoldId: hold.GetHoldId(),
	})
	if got := status.Code(err); got != codes.FailedPrecondition {
		t.Fatalf("confirming exactly at expiry returned %s; want FailedPrecondition", got)
	}
	seats, err := client.ListSeats(ctx, &inventoryv1.ListSeatsRequest{SessionId: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	assertSeatMap(t, seats, inventoryv1.SeatState_SEAT_STATE_AVAILABLE)
}

func TestHoldSeatReplacesExpiredHold(t *testing.T) {
	client, setTime := newClockedClient(t, time.Date(2030, time.January, 1, 12, 0, 0, 0, time.UTC))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	original := holdA12(t, ctx, client, "hold-1")
	setTime(original.GetExpiresAt().AsTime())

	if replay := holdA12(t, ctx, client, "hold-1"); !proto.Equal(original, replay) {
		t.Fatalf("retry after expiry returned %v; want the original response %v", replay, original)
	}
	// Do not read the map first: HoldSeat must recognize expiry on its own.
	replacement := holdA12(t, ctx, client, "hold-2")
	if replacement.GetHoldId() == original.GetHoldId() {
		t.Fatal("replacement unexpectedly reused the expired hold ID")
	}

	_, err := client.ConfirmSeat(ctx, &inventoryv1.ConfirmSeatRequest{
		SessionId: "demo", SeatId: "A12", HoldId: original.GetHoldId(),
	})
	if got := status.Code(err); got != codes.FailedPrecondition {
		t.Fatalf("confirming the old hold after replacement returned %s; want FailedPrecondition", got)
	}
	seats, err := client.ListSeats(ctx, &inventoryv1.ListSeatsRequest{SessionId: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	assertSeatMap(t, seats, inventoryv1.SeatState_SEAT_STATE_HELD)
}

func holdA12(t *testing.T, ctx context.Context, client inventoryv1.SeatInventoryServiceClient, operationID string) *inventoryv1.HoldSeatResponse {
	t.Helper()
	res, err := client.HoldSeat(ctx, &inventoryv1.HoldSeatRequest{
		SessionId: "demo", SeatId: "A12", OperationId: operationID,
	})
	if err != nil {
		t.Fatalf("holding A12 with operation %q: %v", operationID, err)
	}
	if res.GetHoldId() == "" || !res.GetExpiresAt().IsValid() {
		t.Fatalf("expected hold ID and valid expiry, got %v", res)
	}
	return res
}
