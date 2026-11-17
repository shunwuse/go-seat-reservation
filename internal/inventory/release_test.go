package inventory_test

import (
	"context"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestReleaseHoldReplayAcrossStores(t *testing.T) {
	for _, name := range []string{"memory", "postgres"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			client := newReleaseTestClient(t, ctx, name)
			first := holdA12(t, ctx, client, "first")
			req := &inventoryv1.ReleaseHoldRequest{SessionId: "demo", SeatId: "A12", HoldId: first.GetHoldId()}
			if _, err := client.ReleaseHold(ctx, req); err != nil {
				t.Fatalf("release original hold: %v", err)
			}

			second := holdA12(t, ctx, client, "second")
			if _, err := client.ReleaseHold(ctx, req); err != nil {
				t.Fatalf("replay release against a replacement hold: %v", err)
			}

			if _, err := client.ConfirmSeat(ctx, &inventoryv1.ConfirmSeatRequest{
				SessionId: "demo", SeatId: "A12", HoldId: second.GetHoldId(),
			}); err != nil {
				t.Fatalf("confirm replacement after old release: %v", err)
			}

			req.HoldId = second.GetHoldId()
			if _, err := client.ReleaseHold(ctx, req); status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("release booked seat: got %v; want FailedPrecondition", err)
			}
		})
	}
}

func TestReleaseAndConfirmHaveExactlyOneWinner(t *testing.T) {
	for _, name := range []string{"memory", "postgres"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			client := newReleaseTestClient(t, ctx, name)
			hold := holdA12(t, ctx, client, "race")
			start := make(chan struct{})
			released := make(chan error, 1)
			confirmed := make(chan error, 1)
			go func() {
				<-start
				_, err := client.ReleaseHold(ctx, &inventoryv1.ReleaseHoldRequest{
					SessionId: "demo", SeatId: "A12", HoldId: hold.GetHoldId(),
				})
				released <- err
			}()
			go func() {
				<-start
				_, err := client.ConfirmSeat(ctx, &inventoryv1.ConfirmSeatRequest{
					SessionId: "demo", SeatId: "A12", HoldId: hold.GetHoldId(),
				})
				confirmed <- err
			}()
			close(start)

			releaseCode, confirmCode := status.Code(<-released), status.Code(<-confirmed)
			var want inventoryv1.SeatState
			switch {
			case releaseCode == codes.OK && confirmCode == codes.FailedPrecondition:
				want = inventoryv1.SeatState_SEAT_STATE_AVAILABLE
			case confirmCode == codes.OK && releaseCode == codes.FailedPrecondition:
				want = inventoryv1.SeatState_SEAT_STATE_BOOKED
			default:
				t.Fatalf("release=%s confirm=%s; want one winner and one conflict", releaseCode, confirmCode)
			}

			res, err := client.ListSeats(ctx, &inventoryv1.ListSeatsRequest{SessionId: "demo"})
			if err != nil {
				t.Fatal(err)
			}

			assertSeatMap(t, res, want)
		})
	}
}

func TestReleaseRejectsExpiredHoldWithReplacement(t *testing.T) {
	client, setTime := newClockedClient(t, time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	hold := holdA12(t, t.Context(), client, "first")
	req := &inventoryv1.ReleaseHoldRequest{SessionId: "demo", SeatId: "A12", HoldId: hold.GetHoldId()}
	setTime(hold.GetExpiresAt().AsTime())

	if _, err := client.ReleaseHold(t.Context(), req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("release exactly at expiry: got %v; want FailedPrecondition", err)
	}

	replacement := holdA12(t, t.Context(), client, "second")
	if _, err := client.ReleaseHold(t.Context(), req); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("release replaced hold: got %v; want FailedPrecondition", err)
	}

	if _, err := client.ConfirmSeat(t.Context(), &inventoryv1.ConfirmSeatRequest{
		SessionId: "demo", SeatId: "A12", HoldId: replacement.GetHoldId(),
	}); err != nil {
		t.Fatalf("confirm replacement: %v", err)
	}
}

func newReleaseTestClient(t *testing.T, ctx context.Context, name string) inventoryv1.SeatInventoryServiceClient {
	t.Helper()

	if name == "postgres" {
		return newPostgresTestClient(t, ctx, newPostgresTestPool(t).Config())
	}

	return newClient(t)
}
