package reservation_test

import (
	"testing"

	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/inventory"
	"example.com/seat-reservation/internal/reservation"
)

func TestWaitlistPositionsFollowOnlyTheWaitingEntriesForOneSeat(t *testing.T) {
	for _, storage := range []string{"memory", "postgres"} {
		t.Run(storage, func(t *testing.T) {
			seats := waitlistInventoryClient(t, inventory.NewSessionServer(
				inventory.NewServer("demo", []string{"A12", "A13"}),
				inventory.NewServer("evening", []string{"A12"}),
			))
			var bookings *reservation.Server
			if storage == "postgres" {
				bookings = openWaitlistReservation(t, newReservationTestDatabase(t), seats)
			} else {
				bookings = reservation.NewServer(seats)
			}

			verifyWaitlistPositions(t, bookings)
		})
	}
}

func verifyWaitlistPositions(t *testing.T, bookings *reservation.Server) {
	t.Helper()

	ctx := t.Context()
	hold := func(session, seat string) string {
		res, err := bookings.CreateReservation(ctx, &reservationv1.CreateReservationRequest{
			SessionId: session, SeatId: seat, CustomerId: "alice",
		})
		if err != nil {
			t.Fatal(err)
		}

		return res.GetReservation().GetReservationId()
	}
	join := func(session, seat, customer string, position int32) string {
		res, err := bookings.JoinWaitlist(ctx, &reservationv1.JoinWaitlistRequest{
			SessionId: session, SeatId: seat, CustomerId: customer,
		})
		if err != nil {
			t.Fatal(err)
		}
		entry := res.GetEntry()
		if entry.GetPosition() != position {
			t.Fatalf("%s joined %s/%s with position %d; want %d", customer, session, seat, entry.GetPosition(), position)
		}

		return entry.GetId()
	}
	list := func(session, customer string) []*reservationv1.WaitlistEntry {
		res, err := bookings.ListWaitlist(ctx, &reservationv1.ListWaitlistRequest{SessionId: session, CustomerId: customer})
		if err != nil {
			t.Fatal(err)
		}

		return res.GetEntries()
	}
	find := func(session, customer, id string) *reservationv1.WaitlistEntry {
		for _, entry := range list(session, customer) {
			if entry.GetId() == id {
				return entry
			}
		}

		t.Fatalf("missing entry %s for %s in %s", id, customer, session)
		return nil
	}

	owner := hold("demo", "A12")
	hold("demo", "A13")
	hold("evening", "A12")
	first := join("demo", "A12", "bob", 1)
	second := join("demo", "A12", "carol", 2)
	third := join("demo", "A12", "dan", 3)
	otherSeat := join("demo", "A13", "dan", 1)
	otherSession := join("evening", "A12", "dan", 1)
	if got := len(list("demo", "unknown")); got != 0 {
		t.Fatalf("stranger received %d entries; want no entries", got)
	}
	if len(list("demo", "dan")) != 2 || len(list("evening", "dan")) != 1 {
		t.Fatal("entries leaked across seats, customers, or sessions")
	}

	left, err := bookings.LeaveWaitlist(ctx, &reservationv1.LeaveWaitlistRequest{Id: first, CustomerId: "bob"})
	if err != nil || left.GetEntry().Position != nil {
		t.Fatalf("withdrawn entry must have no position: %v %v", left, err)
	}
	if got := find("demo", "dan", third).GetPosition(); got != 2 {
		t.Fatalf("Dan's position after Bob leaves: %d; want 2", got)
	}
	if again := join("demo", "A12", "carol", 1); again != second {
		t.Fatal("a duplicate join created a new entry")
	}

	releasePilotSeat(t, bookings, owner, "alice")
	startWaitlistWorker(t, bookings)
	waitForOffer(t, bookings, "carol", second)
	if entry := find("demo", "carol", second); entry.GetState() != reservationv1.WaitlistState_WAITLIST_STATE_OFFERED || entry.Position != nil {
		t.Fatalf("offered entry must have no position: %v", entry)
	}
	if got := find("demo", "dan", third).GetPosition(); got != 1 {
		t.Fatalf("Dan's position after promotion: %d; want 1", got)
	}

	_, err = bookings.ConfirmReservation(ctx, &reservationv1.ConfirmReservationRequest{ReservationId: second, CustomerId: "carol"})
	if err != nil {
		t.Fatal(err)
	}
	waitlistEventually(t, func() bool {
		entry := find("demo", "dan", third)

		return entry.GetState() == reservationv1.WaitlistState_WAITLIST_STATE_CLOSED && entry.Position == nil
	}, "booking did not close the remaining waitlist")
	if find("demo", "dan", otherSeat).GetPosition() != 1 || find("evening", "dan", otherSession).GetPosition() != 1 {
		t.Fatal("promoting or booking a seat changed another queue's position")
	}
}
