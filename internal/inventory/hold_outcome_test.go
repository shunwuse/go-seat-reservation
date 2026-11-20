package inventory_test

import (
	"testing"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	"example.com/seat-reservation/internal/inventory"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestResolveHoldOutcomeDoesNotCreateOrRenewHolds(t *testing.T) {
	for _, storage := range []string{"memory", "postgres"} {
		t.Run(storage, func(t *testing.T) {
			ctx := t.Context()
			ids := []string{"A12", "A13"}
			service := inventory.NewServer("demo", ids)
			if storage == "postgres" {
				pool := newPostgresTestPool(t)
				var err error
				service, err = inventory.NewPostgresServer(ctx, pool, "demo", ids)
				if err != nil {
					t.Fatal(err)
				}
			}
			server := inventory.NewSessionServer(service)

			missing := &inventoryv1.ResolveHoldOutcomeRequest{SessionId: "demo", SeatId: "A12", OperationId: "missing"}
			for range 2 {
				outcome, err := server.ResolveHoldOutcome(ctx, missing)
				if err != nil || outcome.GetHold() != nil {
					t.Fatalf("missing outcome: %v, %v", outcome, err)
				}
			}
			late := &inventoryv1.HoldSeatRequest{SessionId: "demo", SeatId: "A12", OperationId: "missing"}
			if _, err := server.HoldSeat(ctx, late); status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("fenced Hold: got %v; want FailedPrecondition", err)
			}

			original, err := server.HoldSeat(ctx, &inventoryv1.HoldSeatRequest{
				SessionId: "demo", SeatId: "A12", OperationId: "committed",
			})
			if err != nil {
				t.Fatalf("fresh operation could not acquire the seat: %v", err)
			}
			resolved, err := server.ResolveHoldOutcome(ctx, &inventoryv1.ResolveHoldOutcomeRequest{
				SessionId: "demo", SeatId: "A12", OperationId: "committed",
			})
			if err != nil || !proto.Equal(resolved.GetHold(), original) {
				t.Fatalf("committed outcome = %v, %v; want %v", resolved, err, original)
			}
			if outcome, err := server.ResolveHoldOutcome(ctx, missing); err != nil || outcome.GetHold() != nil {
				t.Fatalf("replay of a no-hold outcome returned a later hold: %v, %v", outcome, err)
			}
			if _, err := server.ResolveHoldOutcome(ctx, &inventoryv1.ResolveHoldOutcomeRequest{
				SessionId: "demo", SeatId: "A13", OperationId: "committed",
			}); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("outcome resolved for the wrong seat: %v", err)
			}
		})
	}
}
