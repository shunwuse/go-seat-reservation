package reservation_test

import (
	"context"
	"slices"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/inventory"
	"example.com/seat-reservation/internal/reservation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestListReservations(t *testing.T) {
	for _, tt := range []struct {
		name      string
		newClient func(*testing.T, inventoryv1.SeatInventoryServiceClient) reservationv1.ReservationServiceClient
	}{
		{"memory", func(t *testing.T, seats inventoryv1.SeatInventoryServiceClient) reservationv1.ReservationServiceClient {
			conn := newConn(t, func(server *grpc.Server) {
				reservationv1.RegisterReservationServiceServer(server, reservation.NewServer(seats))
			})
			return reservationv1.NewReservationServiceClient(conn)
		}},
		{"postgres", func(t *testing.T, seats inventoryv1.SeatInventoryServiceClient) reservationv1.ReservationServiceClient {
			cfg := newReservationTestDatabase(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			return newPostgresReservationClient(t, ctx, cfg, seats)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			demo := inventory.NewServer("demo", []string{"A11", "A12", "A13"})
			other := inventory.NewServer("other", []string{"A11"})
			inventoryConn := newConn(t, func(server *grpc.Server) {
				// Each Inventory instance owns one session. Route holds to both for this fixture.
				inventoryv1.RegisterSeatInventoryServiceServer(server, &inventoryWithHoldHandler{
					SeatInventoryServiceServer: demo,
					hold: func(ctx context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
						if req.GetSessionId() == "other" {
							return other.HoldSeat(ctx, req)
						}
						return demo.HoldSeat(ctx, req)
					},
				})
			})
			client := tt.newClient(t, inventoryv1.NewSeatInventoryServiceClient(inventoryConn))
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			create := func(session, customer, seat string) string {
				t.Helper()
				res, err := client.CreateReservation(ctx, &reservationv1.CreateReservationRequest{
					SessionId: session, CustomerId: customer, SeatId: seat,
				})
				if err != nil {
					t.Fatalf("create reservation for %s/%s/%s: %v", session, customer, seat, err)
				}
				id := res.GetReservation().GetReservationId()
				if id == "" {
					t.Fatal("create returned no reservation ID")
				}
				return id
			}
			a12 := create("demo", "alice", "A12")
			a11 := create("demo", "alice", "A11")
			create("demo", "bob", "A13")
			create("other", "alice", "A11")

			list, err := client.ListReservations(ctx, &reservationv1.ListReservationsRequest{SessionId: "demo", CustomerId: "alice"})
			if err != nil {
				t.Fatalf("list reservations: %v", err)
			}
			var ids []string
			for _, record := range list.GetReservations() {
				ids = append(ids, record.GetReservationId())
			}
			if want := []string{a11, a12}; !slices.Equal(ids, want) {
				t.Fatalf("reservation IDs = %v; want %v in seat order", ids, want)
			}

			empty, err := client.ListReservations(ctx, &reservationv1.ListReservationsRequest{SessionId: "demo", CustomerId: "nobody"})
			if err != nil || len(empty.GetReservations()) != 0 {
				t.Fatalf("list with no matches returned (%v, %v); want an empty list", empty, err)
			}
			for _, req := range []*reservationv1.ListReservationsRequest{
				{SessionId: "demo"},
				{SessionId: " ", CustomerId: "alice"},
			} {
				if _, err := client.ListReservations(ctx, req); status.Code(err) != codes.InvalidArgument {
					t.Errorf("list with %v returned %v; want InvalidArgument", req, err)
				}
			}
		})
	}
}
