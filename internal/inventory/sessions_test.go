package inventory_test

import (
	"context"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"example.com/seat-reservation/internal/inventory"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSessionInventoryIsolation(t *testing.T) {
	for _, storage := range []string{"memory", "postgres"} {
		t.Run(storage, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			client := sessionTestClient(t, ctx, storage)
			first := holdA12(t, ctx, client, "same-operation")
			assertSessionSeat(t, ctx, client, "evening", inventoryv1.SeatState_SEAT_STATE_AVAILABLE)

			second, err := client.HoldSeat(ctx, &inventoryv1.HoldSeatRequest{
				SessionId: "evening", SeatId: "A12", OperationId: "same-operation",
			})
			if err != nil || second.GetHoldId() == "" || second.GetHoldId() == first.GetHoldId() {
				t.Fatalf("hold in evening: got (%v, %v); want independent hold", second, err)
			}

			_, err = client.ReleaseHold(ctx, &inventoryv1.ReleaseHoldRequest{
				SessionId: "evening", SeatId: "A12", HoldId: first.GetHoldId(),
			})
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("use demo hold in evening: got %v; want FailedPrecondition", err)
			}
			if _, err := client.ReleaseHold(ctx, &inventoryv1.ReleaseHoldRequest{
				SessionId: "demo", SeatId: "A12", HoldId: first.GetHoldId(),
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := client.ConfirmSeat(ctx, &inventoryv1.ConfirmSeatRequest{
				SessionId: "evening", SeatId: "A12", HoldId: second.GetHoldId(),
			}); err != nil {
				t.Fatal(err)
			}

			assertSessionSeat(t, ctx, client, "demo", inventoryv1.SeatState_SEAT_STATE_AVAILABLE)
			assertSessionSeat(t, ctx, client, "evening", inventoryv1.SeatState_SEAT_STATE_BOOKED)
			for id, want := range map[string]codes.Code{"  ": codes.InvalidArgument, "unknown": codes.NotFound} {
				_, err := client.ListSeats(ctx, &inventoryv1.ListSeatsRequest{SessionId: id})
				if status.Code(err) != want {
					t.Fatalf("list session %q: got %v; want %s", id, err, want)
				}
			}
		})
	}
}

func sessionTestClient(t *testing.T, ctx context.Context, storage string) inventoryv1.SeatInventoryServiceClient {
	t.Helper()

	var sessions []*inventory.Server
	if storage == "postgres" {
		pool := newPostgresTestPool(t)
		for _, id := range []string{"demo", "evening"} {
			server, err := inventory.NewPostgresServer(ctx, pool, id, []string{"A12"})
			if err != nil {
				t.Fatal(err)
			}

			sessions = append(sessions, server)
		}
	} else {
		sessions = []*inventory.Server{
			inventory.NewServer("demo", []string{"A12"}),
			inventory.NewServer("evening", []string{"A12"}),
		}
	}

	return newClientForServer(t, inventory.NewSessionServer(sessions...))
}

func assertSessionSeat(t *testing.T, ctx context.Context, client inventoryv1.SeatInventoryServiceClient, id string, want inventoryv1.SeatState) {
	t.Helper()

	res, err := client.ListSeats(ctx, &inventoryv1.ListSeatsRequest{SessionId: id})
	if err != nil {
		t.Fatal(err)
	}

	seats := res.GetSeats()
	if len(seats) != 1 || seats[0].GetSeatId() != "A12" || seats[0].GetState() != want {
		t.Fatalf("session %q seats = %v; want A12 %s", id, seats, want)
	}
}
