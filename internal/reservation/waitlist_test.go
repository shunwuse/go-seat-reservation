package reservation_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/inventory"
	"example.com/seat-reservation/internal/reservation"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestWaitlistBlocksDirectHoldsAndAdvancesInOrder(t *testing.T) {
	var clock atomic.Int64
	clock.Store(time.Now().UnixNano())
	seats := inventory.NewServerWithClock("demo", []string{"A12"}, func() time.Time {
		return time.Unix(0, clock.Load())
	})
	bookings := reservation.NewServer(waitlistInventoryClient(t, seats))
	ctx := t.Context()

	alice := holdPilotSeat(t, bookings, "alice")
	if _, err := bookings.JoinWaitlist(ctx, &reservationv1.JoinWaitlistRequest{
		SessionId: "demo", SeatId: "A12", CustomerId: "alice",
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("owner can join their own hold: %v", err)
	}
	bob := joinPilotSeat(t, bookings, "bob")
	if again := joinPilotSeat(t, bookings, "bob"); again != bob {
		t.Fatal("duplicate enrollment was appended")
	}
	carol := joinPilotSeat(t, bookings, "carol")
	_ = joinPilotSeat(t, bookings, "dan")

	if _, err := bookings.LeaveWaitlist(ctx, &reservationv1.LeaveWaitlistRequest{Id: bob, CustomerId: "carol"}); status.Code(err) != codes.NotFound {
		t.Fatalf("cross-customer withdrawal: got %v; want NotFound", err)
	}
	releasePilotSeat(t, bookings, alice, "alice")

	// Inventory is free, and there is no worker yet. Admission must still
	// reject this direct Hold because Bob is waiting ahead of it.
	if _, err := bookings.CreateReservation(ctx, &reservationv1.CreateReservationRequest{
		SessionId: "demo", SeatId: "A12", CustomerId: "walk-in",
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("direct hold bypassed queue: %v", err)
	}

	startWaitlistWorker(t, bookings)
	bobOffer := waitForOffer(t, bookings, "bob", bob)
	if got := waitlistState(t, bookings, "carol"); got != reservationv1.WaitlistState_WAITLIST_STATE_WAITING {
		t.Fatalf("Carol advanced ahead of Bob: %s", got)
	}
	clock.Store(bobOffer.GetExpiresAt().AsTime().UnixNano())
	waitForOffer(t, bookings, "carol", carol)

	if _, err := bookings.ConfirmReservation(ctx, &reservationv1.ConfirmReservationRequest{
		ReservationId: carol, CustomerId: "carol",
	}); err != nil {
		t.Fatalf("confirm auto-held reservation: %v", err)
	}
	waitlistEventually(t, func() bool {
		return waitlistState(t, bookings, "dan") == reservationv1.WaitlistState_WAITLIST_STATE_CLOSED
	}, "booked seat did not close the remainder of its queue")
}

func TestWaitlistOffersEverySeatInBothSessions(t *testing.T) {
	sessionIDs := []string{"demo", "evening"}
	var seatIDs []string
	for row := 'A'; row <= 'F'; row++ {
		for number := 11; number <= 18; number++ {
			seatIDs = append(seatIDs, fmt.Sprintf("%c%d", row, number))
		}
	}

	seats := inventory.NewSessionServer(
		inventory.NewServer(sessionIDs[0], seatIDs),
		inventory.NewServer(sessionIDs[1], seatIDs),
	)
	bookings := reservation.NewServer(waitlistInventoryClient(t, seats))
	ctx := t.Context()
	const owner, waiter = "owner", "waiter"

	for _, sessionID := range sessionIDs {
		for _, seatID := range seatIDs {
			hold, err := bookings.CreateReservation(ctx, &reservationv1.CreateReservationRequest{
				SessionId: sessionID, SeatId: seatID, CustomerId: owner,
			})
			if err != nil {
				t.Fatalf("hold %s/%s: %v", sessionID, seatID, err)
			}

			_, err = bookings.JoinWaitlist(ctx, &reservationv1.JoinWaitlistRequest{
				SessionId: sessionID, SeatId: seatID, CustomerId: waiter,
			})
			if err != nil {
				t.Fatalf("queue for %s/%s: %v", sessionID, seatID, err)
			}
			releasePilotSeat(t, bookings, hold.GetReservation().GetReservationId(), owner)
		}
	}

	startWaitlistWorker(t, bookings)
	for _, sessionID := range sessionIDs {
		waitlistEventually(t, func() bool {
			list, err := bookings.ListReservations(ctx, &reservationv1.ListReservationsRequest{
				SessionId: sessionID, CustomerId: waiter,
			})
			if err != nil {
				t.Fatal(err)
			}

			seats := make(map[string]bool)
			for _, record := range list.GetReservations() {
				seatID := record.GetSeatId()
				if seats[seatID] || record.GetState() != reservationv1.ReservationState_RESERVATION_STATE_HELD {
					t.Fatalf("invalid offer in %s: %v", sessionID, record)
				}
				seats[seatID] = true
			}

			return len(seats) == len(seatIDs)
		}, "one or more seats did not promote in "+sessionID)
	}
}

func TestPostgresWaitlistRecoversOfferCommittedBeforeRestart(t *testing.T) {
	cfg := newReservationTestDatabase(t)
	seats := waitlistInventoryClient(t, inventory.NewServer("demo", []string{"A12"}))
	var bob string
	var committed *inventoryv1.OfferWaitlistHoldResponse

	if !t.Run("offer response lost before local commit", func(t *testing.T) {
		bookings := openWaitlistReservation(t, cfg, seats)
		alice := holdPilotSeat(t, bookings, "alice")
		bob = joinPilotSeat(t, bookings, "bob")
		releasePilotSeat(t, bookings, alice, "alice")

		// This is the committed downstream write that outlives Reservation.
		var err error
		committed, err = seats.OfferWaitlistHold(t.Context(), &inventoryv1.OfferWaitlistHoldRequest{
			SessionId: "demo", SeatId: "A12", OperationId: bob,
		})
		if err != nil {
			t.Fatal(err)
		}
	}) {
		return
	}

	if !t.Run("restart finishes the same offer", func(t *testing.T) {
		bookings := openWaitlistReservation(t, cfg, seats)
		startWaitlistWorker(t, bookings)
		res := waitForOffer(t, bookings, "bob", bob)
		if !proto.Equal(res.GetExpiresAt(), committed.GetExpiresAt()) {
			t.Fatal("recovery generated a fresh expiry instead of replaying the original offer")
		}
	}) {
		return
	}

	t.Run("later restart preserves a single reservation", func(t *testing.T) {
		bookings := openWaitlistReservation(t, cfg, seats)
		if got := waitlistState(t, bookings, "bob"); got != reservationv1.WaitlistState_WAITLIST_STATE_OFFERED {
			t.Fatalf("stored waitlist state = %s; want OFFERED", got)
		}
		waitForOffer(t, bookings, "bob", bob)
	})
}

func TestWaitlistWithdrawalCancelsAnUnrecordedOffer(t *testing.T) {
	seats := waitlistInventoryClient(t, inventory.NewServer("demo", []string{"A12"}))
	bookings := reservation.NewServer(seats)
	alice := holdPilotSeat(t, bookings, "alice")
	bob := joinPilotSeat(t, bookings, "bob")
	carol := joinPilotSeat(t, bookings, "carol")
	releasePilotSeat(t, bookings, alice, "alice")

	ctx := t.Context()
	offer := &inventoryv1.OfferWaitlistHoldRequest{SessionId: "demo", SeatId: "A12", OperationId: bob}
	if _, err := seats.OfferWaitlistHold(ctx, offer); err != nil {
		t.Fatal(err)
	}
	res, err := bookings.LeaveWaitlist(ctx, &reservationv1.LeaveWaitlistRequest{Id: bob, CustomerId: "bob"})
	if err != nil || res.GetEntry().GetState() != reservationv1.WaitlistState_WAITLIST_STATE_WITHDRAWN {
		t.Fatalf("withdraw an offer not yet saved locally: %v %v", res, err)
	}
	if _, err := seats.OfferWaitlistHold(ctx, offer); status.Code(err) != codes.Aborted {
		t.Fatalf("withdrawn offer was replayed: %v", err)
	}

	startWaitlistWorker(t, bookings)
	waitForOffer(t, bookings, "carol", carol)
}

func openWaitlistReservation(t *testing.T, cfg *pgxpool.Config, seats inventoryv1.SeatInventoryServiceClient) *reservation.Server {
	t.Helper()

	pool, err := pgxpool.NewWithConfig(t.Context(), cfg.Copy())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	return reservation.NewPostgresServer(seats, pool)
}

func waitlistInventoryClient(t *testing.T, seats inventoryv1.SeatInventoryServiceServer) inventoryv1.SeatInventoryServiceClient {
	t.Helper()

	conn := newConn(t, func(server *grpc.Server) {
		inventoryv1.RegisterSeatInventoryServiceServer(server, seats)
	})

	return inventoryv1.NewSeatInventoryServiceClient(conn)
}

func startWaitlistWorker(t *testing.T, bookings *reservation.Server) {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)

		bookings.RunWaitlist(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

func holdPilotSeat(t *testing.T, bookings *reservation.Server, customer string) string {
	t.Helper()

	res, err := bookings.CreateReservation(t.Context(), &reservationv1.CreateReservationRequest{
		SessionId: "demo", SeatId: "A12", CustomerId: customer,
	})
	if err != nil {
		t.Fatal(err)
	}

	return res.GetReservation().GetReservationId()
}

func releasePilotSeat(t *testing.T, bookings *reservation.Server, id, customer string) {
	t.Helper()

	if _, err := bookings.ReleaseReservationHold(t.Context(), &reservationv1.ReleaseReservationHoldRequest{
		ReservationId: id, CustomerId: customer,
	}); err != nil {
		t.Fatal(err)
	}
}

func joinPilotSeat(t *testing.T, bookings *reservation.Server, customer string) string {
	t.Helper()

	res, err := bookings.JoinWaitlist(t.Context(), &reservationv1.JoinWaitlistRequest{
		SessionId: "demo", SeatId: "A12", CustomerId: customer,
	})
	if err != nil || res.GetEntry().GetState() != reservationv1.WaitlistState_WAITLIST_STATE_WAITING {
		t.Fatalf("join for %s: %v %v", customer, res, err)
	}

	return res.GetEntry().GetId()
}

func waitlistState(t *testing.T, bookings *reservation.Server, customer string) reservationv1.WaitlistState {
	t.Helper()

	res, err := bookings.ListWaitlist(t.Context(), &reservationv1.ListWaitlistRequest{SessionId: "demo", CustomerId: customer})
	if err != nil || len(res.GetEntries()) != 1 {
		t.Fatalf("waitlist for %s: %v %v", customer, res, err)
	}

	return res.GetEntries()[0].GetState()
}

func waitForOffer(t *testing.T, bookings *reservation.Server, customer, id string) *reservationv1.Reservation {
	t.Helper()

	var offer *reservationv1.Reservation
	waitlistEventually(t, func() bool {
		res, err := bookings.ListReservations(t.Context(), &reservationv1.ListReservationsRequest{SessionId: "demo", CustomerId: customer})
		if err != nil || len(res.GetReservations()) > 1 {
			t.Fatalf("invalid reservations for %s: %v %v", customer, res, err)
		}
		if len(res.GetReservations()) == 0 {
			return false
		}

		offer = res.GetReservations()[0]

		return true
	}, "auto-held reservation was not persisted")
	if offer.GetReservationId() != id || offer.GetState() != reservationv1.ReservationState_RESERVATION_STATE_HELD {
		t.Fatalf("unexpected offer %v, want held reservation %q", offer, id)
	}

	return offer
}

func waitlistEventually(t *testing.T, check func() bool, failure string) {
	t.Helper()

	deadline := time.Now().Add(4 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatal(failure)
		}

		time.Sleep(20 * time.Millisecond)
	}
}
