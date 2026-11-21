package reservation_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/inventory"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestPostgresReplicasOrderHoldRecoveryAndAdmission(t *testing.T) {
	cfg := newReservationTestDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	seats := inventory.NewServer("demo", []string{"A12", "A13"})
	entered, resume := make(chan struct{}, 1), make(chan struct{})
	var resolutions atomic.Int32
	inventoryClient := waitlistInventoryClient(t, &inventoryWithRecoveryFault{
		SeatInventoryServiceServer: &inventoryWithHoldHandler{
			SeatInventoryServiceServer: seats,
			hold: func(ctx context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
				if req.GetSeatId() == "A12" {
					select {
					case entered <- struct{}{}:
					default:
					}
					select {
					case <-ctx.Done():
						return nil, status.FromContextError(ctx.Err()).Err()
					case <-resume:
					}
				}

				return seats.HoldSeat(ctx, req)
			},
		},
		resolve: func(ctx context.Context, req *inventoryv1.ResolveHoldOutcomeRequest) (*inventoryv1.ResolveHoldOutcomeResponse, error) {
			resolutions.Add(1)
			return seats.ResolveHoldOutcome(ctx, req)
		},
	})
	a := openWaitlistReservation(t, cfg, inventoryClient)
	b := openWaitlistReservation(t, cfg, inventoryClient)
	result := make(chan error, 1)
	go func() {
		_, err := a.CreateReservation(ctx, &reservationv1.CreateReservationRequest{SessionId: "demo", SeatId: "A12", CustomerId: "alice"})
		result <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("A did not reach Inventory with a durable intent")
	}

	if err := b.RecoverPendingHolds(ctx); err != nil {
		t.Fatal(err)
	}
	join := &reservationv1.JoinWaitlistRequest{SessionId: "demo", SeatId: "A12", CustomerId: "bob"}
	bounded, stop := context.WithTimeout(ctx, 60*time.Millisecond)
	_, err := b.JoinWaitlist(bounded, join)
	stop()
	if status.Code(err) != codes.DeadlineExceeded || resolutions.Load() != 0 {
		t.Fatalf("B raced the in-flight Hold: join=%v, resolutions=%d", err, resolutions.Load())
	}
	if _, err := b.CreateReservation(ctx, &reservationv1.CreateReservationRequest{SessionId: "demo", SeatId: "A13", CustomerId: "other"}); err != nil {
		t.Fatalf("the adjacent seat should be independent: %v", err)
	}
	close(resume)
	if err := <-result; err != nil {
		t.Fatalf("A lost its Hold to recovery: %v", err)
	}
	entry, err := b.JoinWaitlist(ctx, join)
	if err != nil || entry.GetEntry().GetPosition() != 1 {
		t.Fatalf("B did not enroll behind the committed Hold: %v, %v", entry, err)
	}
}

func TestPostgresReplicaRecoversAfterGuardConnectionDies(t *testing.T) {
	cfg := newReservationTestDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	seats := inventory.NewServer("demo", []string{"A12"})
	type outcome struct {
		id   string
		hold *inventoryv1.HoldSeatResponse
	}
	committed := make(chan outcome, 1)
	resume := make(chan struct{})
	inventoryClient := waitlistInventoryClient(t, &inventoryWithHoldHandler{
		SeatInventoryServiceServer: seats,
		hold: func(ctx context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
			held, err := seats.HoldSeat(ctx, req)
			if err != nil {
				return nil, err
			}
			select {
			case committed <- outcome{req.GetOperationId(), held}:
			default:
			}
			select {
			case <-ctx.Done():
				return nil, status.FromContextError(ctx.Err()).Err()
			case <-resume:
				return held, nil
			}
		},
	})
	aCfg := cfg.Copy()
	// The unique test search_path names the isolated database schema.
	name := aCfg.ConnConfig.RuntimeParams["search_path"]
	aCfg.ConnConfig.RuntimeParams["application_name"] = name
	a := openWaitlistReservation(t, aCfg, inventoryClient)
	b := openWaitlistReservation(t, cfg, inventoryClient)
	admin, err := pgxpool.NewWithConfig(ctx, cfg.Copy())
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	result := make(chan error, 1)
	go func() {
		_, err := a.CreateReservation(ctx, &reservationv1.CreateReservationRequest{SessionId: "demo", SeatId: "A12", CustomerId: "alice"})
		result <- err
	}()
	var saved outcome
	select {
	case saved = <-committed:
	case <-ctx.Done():
		t.Fatal("Inventory did not commit the original Hold")
	}
	var killed bool
	if err := admin.QueryRow(ctx, `SELECT pg_terminate_backend(pg_stat_activity.pid)
		FROM pg_stat_activity JOIN pg_locks USING (pid)
		WHERE application_name = $1 AND locktype = 'advisory' AND granted`, name).Scan(&killed); err != nil || !killed {
		t.Fatalf("terminate A's seat guard connection: %v, %v", killed, err)
	}
	close(resume)
	if err := <-result; status.Code(err) != codes.Unavailable {
		t.Fatalf("A continued writing on another connection after losing its lock: %v", err)
	}
	if err := b.RecoverPendingHolds(ctx); err != nil {
		t.Fatal(err)
	}
	request := &reservationv1.GetReservationRequest{ReservationId: saved.id, CustomerId: "alice"}
	recovered, err := b.GetReservation(ctx, request)
	if err != nil || !proto.Equal(recovered.GetReservation().GetExpiresAt(), saved.hold.GetExpiresAt()) {
		t.Fatalf("B did not recover the original deadline: %v, %v", recovered, err)
	}
	var id string
	var records, pending int
	if err := admin.QueryRow(ctx, `SELECT hold_id,
		(SELECT count(*) FROM reservations), (SELECT count(*) FROM reservation_hold_intents)
		FROM reservations WHERE reservation_id = $1`, saved.id).Scan(&id, &records, &pending); err != nil {
		t.Fatal(err)
	}
	if id != saved.hold.GetHoldId() || records != 1 || pending != 0 {
		t.Fatalf("expected one reservation with the original Hold and no pending intent: %q %d %d", id, records, pending)
	}
}

func TestPostgresReplicaWorkersKeepTheFifoHead(t *testing.T) {
	cfg := newReservationTestDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()

	seats := inventory.NewServer("demo", []string{"A12"})
	offered := make(chan *inventoryv1.OfferWaitlistHoldResponse, 1)
	aSeats := waitlistInventoryClient(t, &offerResponseGate{SeatInventoryServiceServer: seats, offered: offered})
	bSeats := waitlistInventoryClient(t, seats)
	a := openWaitlistReservation(t, cfg, aSeats)
	b := openWaitlistReservation(t, cfg, bSeats)
	alice := holdPilotSeat(t, a, "alice")
	bob := joinPilotSeat(t, b, "bob")
	carol := joinPilotSeat(t, a, "carol")
	releasePilotSeat(t, a, alice, "alice")
	if _, err := b.CreateReservation(ctx, &reservationv1.CreateReservationRequest{SessionId: "demo", SeatId: "A12", CustomerId: "walk-in"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("B bypassed the waiting queue: %v", err)
	}

	workerCtx, stopA := context.WithCancel(ctx)
	defer stopA()
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.RunWaitlist(workerCtx)
	}()
	var first *inventoryv1.OfferWaitlistHoldResponse
	select {
	case first = <-offered:
	case <-ctx.Done():
		t.Fatal("A did not commit the first offer in Inventory")
	}
	// Give B a chance to attempt promotion while A still owns the head.
	startWaitlistWorker(t, b)
	time.Sleep(125 * time.Millisecond)
	if state := waitlistState(t, b, "bob"); state != reservationv1.WaitlistState_WAITLIST_STATE_WAITING {
		t.Fatalf("B finished an offer still owned by A: %s", state)
	}
	stopA()
	<-done
	booked := waitForOffer(t, b, "bob", bob)
	if !proto.Equal(booked.GetExpiresAt(), first.GetExpiresAt()) || waitlistState(t, a, "carol") != reservationv1.WaitlistState_WAITLIST_STATE_WAITING {
		t.Fatal("takeover must reuse the original offer and not advance Carol")
	}
	releasePilotSeat(t, b, bob, "bob")
	waitForOffer(t, a, "carol", carol)
}

func TestPostgresReplicaNotifiesRemoteStream(t *testing.T) {
	cfg := newReservationTestDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()

	seats := waitlistInventoryClient(t, inventory.NewServer("demo", []string{"A12"}))
	a := openWaitlistReservation(t, cfg, seats)
	b := openWaitlistReservation(t, cfg, seats)
	client := reservationv1.NewReservationServiceClient(newConn(t, func(server *grpc.Server) {
		reservationv1.RegisterReservationServiceServer(server, b)
	}))
	stream, err := client.WatchWaitlistChanges(ctx, &reservationv1.WatchWaitlistChangesRequest{SessionId: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	next := func() {
		t.Helper()

		if _, err := stream.Recv(); err != nil {
			t.Fatal(err)
		}
	}
	next() // Register the remote gRPC watcher before starting the listener.
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.RunPostgresInvalidations(ctx, cfg.ConnConfig)
	}()
	defer func() {
		cancel()
		<-done
	}()
	next() // Initial resync means B's LISTEN is active.
	startWaitlistWorker(t, b)

	alice := holdPilotSeat(t, a, "alice")
	next()
	bob := joinPilotSeat(t, a, "bob")
	next()
	request := &reservationv1.ListWaitlistRequest{SessionId: "demo", CustomerId: "bob"}
	queue, err := client.ListWaitlist(ctx, request)
	if err != nil || len(queue.GetEntries()) != 1 || queue.GetEntries()[0].GetId() != bob || queue.GetEntries()[0].GetPosition() != 1 {
		t.Fatalf("notification did not expose the committed queue entry: %v, %v", queue, err)
	}
	releasePilotSeat(t, a, alice, "alice")
	waitForOffer(t, b, "bob", bob)
}

type offerResponseGate struct {
	inventoryv1.SeatInventoryServiceServer
	offered chan<- *inventoryv1.OfferWaitlistHoldResponse
}

func (s *offerResponseGate) OfferWaitlistHold(ctx context.Context, req *inventoryv1.OfferWaitlistHoldRequest) (*inventoryv1.OfferWaitlistHoldResponse, error) {
	held, err := s.SeatInventoryServiceServer.OfferWaitlistHold(ctx, req)
	if err != nil {
		return nil, err
	}
	select {
	case s.offered <- held:
	default:
	}
	<-ctx.Done()

	return nil, status.FromContextError(ctx.Err()).Err()
}
