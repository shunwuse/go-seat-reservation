package gateway_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/gateway"
	"example.com/seat-reservation/internal/inventory"
	"example.com/seat-reservation/internal/reservation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

func TestAbortedHoldPropagatesAndPreservesInventoryOutcome(t *testing.T) {
	for _, tc := range []struct {
		name   string
		commit bool
	}{
		{name: "before_inventory_write"},
		{name: "after_inventory_commit", commit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			seats := &abortHoldInventory{
				SeatInventoryServiceServer: inventory.NewServer("demo", []string{"A12"}),
				commit:                     tc.commit,
				ready:                      make(chan holdAttempt, 2),
				canceled:                   make(chan error, 2),
				resolved:                   make(chan string, 2),
				confirmed:                  make(chan string, 1),
			}
			inventoryConn := tracedConn(t, grpc.EmptyServerOption{}, grpc.EmptyDialOption{}, func(s *grpc.Server) {
				inventoryv1.RegisterSeatInventoryServiceServer(s, seats)
			})
			inventoryClient := inventoryv1.NewSeatInventoryServiceClient(inventoryConn)
			bookings := reservation.NewServer(inventoryClient)
			reservationCanceled := make(chan error, 1)
			reservationConn := tracedConn(t, grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
				result, err := handler(ctx, req)
				if info.FullMethod == reservationv1.ReservationService_CreateReservation_FullMethodName {
					reservationCanceled <- ctx.Err()
				}

				return result, err
			}), grpc.EmptyDialOption{}, func(s *grpc.Server) {
				reservationv1.RegisterReservationServiceServer(s, bookings)
			})
			resolver := gateway.NewResolver(inventoryClient, reservationv1.NewReservationServiceClient(reservationConn), nil)
			handler := gateway.GraphQLHandler(resolver, slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
			gatewayCanceled := make(chan error, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				handler.ServeHTTP(w, r)
				if r.Header.Get("X-Test-Abort-Hold") != "" {
					gatewayCanceled <- r.Context().Err()
				}
			}))
			defer server.Close()

			// Cancel a real HTTP request, not a direct call to a resolver or RPC handler.
			requestCtx, abort := context.WithCancel(ctx)
			defer abort()
			request := cancellationGraphRequest(t, requestCtx, server.URL, holdMutation)
			request.Header.Set("X-Test-Abort-Hold", "1")
			caller := make(chan error, 1)
			go func() {
				response, err := server.Client().Do(request)
				if response != nil {
					_ = response.Body.Close()
				}
				caller <- err
			}()
			attempt := receiveCancellationSignal(t, ctx, "Inventory reaching the pause point", seats.ready)
			if attempt.operationID == "" || (attempt.response != nil) != tc.commit {
				t.Fatalf("unexpected Hold at pause point: %+v", attempt)
			}
			abort()
			for _, hop := range []struct {
				name   string
				result <-chan error
			}{
				{"HTTP caller", caller}, {"Gateway", gatewayCanceled}, {"Reservation", reservationCanceled}, {"Inventory", seats.canceled},
			} {
				if err := receiveCancellationSignal(t, ctx, hop.name, hop.result); !errors.Is(err, context.Canceled) {
					t.Errorf("%s: got %v, want explicit cancellation (not a deadline)", hop.name, err)
				}
			}

			const snapshot = `query { session(id:"demo", customerId:"alice") { seats { state } reservations { id state expiresAt } } }`
			type holdSnapshot struct {
				Session struct {
					Seats        []struct{ State string }
					Reservations []struct{ ID, State, ExpiresAt string }
				}
			}
			wantSeat := "AVAILABLE"
			if tc.commit {
				wantSeat = "HELD"
			}
			readSnapshot := func() holdSnapshot {
				t.Helper()

				var data holdSnapshot
				readCancellationGraphResponse(t, server, cancellationGraphRequest(t, ctx, server.URL, snapshot), &data)
				if len(data.Session.Seats) != 1 || data.Session.Seats[0].State != wantSeat {
					t.Fatalf("unexpected seat state, want %s: %+v", wantSeat, data.Session.Seats)
				}

				return data
			}
			if before := readSnapshot(); len(before.Session.Reservations) != 0 {
				t.Fatalf("canceled foreground request already finalized a reservation: %+v", before)
			}

			// Drive two actual recovery passes after the foreground has exited.
			// The second pass must not attempt the original intent again.
			for range 2 {
				if err := bookings.RecoverPendingHolds(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if resolved := receiveCancellationSignal(t, ctx, "recovered Inventory operation", seats.resolved); resolved != attempt.operationID {
				t.Fatalf("recovery used operation %q, want %q", resolved, attempt.operationID)
			}
			if seats.calls.Load() != 1 || len(seats.resolved) != 0 {
				t.Fatal("cancellation or recovery retried the Hold or left the intent pending")
			}

			after := readSnapshot().Session.Reservations
			if !tc.commit {
				if len(after) != 0 {
					t.Fatalf("recovery created a reservation without a Hold: %+v", after)
				}

				return
			}
			wantExpiry := attempt.response.GetExpiresAt().AsTime().Format(time.RFC3339Nano)
			if len(after) != 1 || after[0].ID != attempt.operationID || after[0].State != "HELD" || after[0].ExpiresAt != wantExpiry {
				t.Fatalf("expected one recovered reservation %q with original expiry %s, got %+v", attempt.operationID, wantExpiry, after)
			}
			confirm, err := json.Marshal(attempt.operationID)
			if err != nil {
				t.Fatal(err)
			}
			query := `mutation { confirmReservation(input:{reservationId:` + string(confirm) + `, customerId:"alice"}) {state} }`
			var confirmed struct{ ConfirmReservation struct{ State string } }
			readCancellationGraphResponse(t, server, cancellationGraphRequest(t, ctx, server.URL, query), &confirmed)
			if hold := receiveCancellationSignal(t, ctx, "confirmed Inventory Hold", seats.confirmed); hold != attempt.response.GetHoldId() || confirmed.ConfirmReservation.State != "CONFIRMED" {
				t.Fatalf("confirmation did not use original Hold %q: got %q, %+v", attempt.response.GetHoldId(), hold, confirmed)
			}
		})
	}
}

type abortHoldInventory struct {
	inventoryv1.SeatInventoryServiceServer
	commit    bool
	calls     atomic.Int32
	ready     chan holdAttempt
	canceled  chan error
	resolved  chan string
	confirmed chan string
}

func (s *abortHoldInventory) HoldSeat(ctx context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
	s.calls.Add(1)
	var committed *inventoryv1.HoldSeatResponse
	if s.commit {
		var err error
		committed, err = s.SeatInventoryServiceServer.HoldSeat(ctx, req)
		if err != nil {
			return nil, err
		}
	}
	s.ready <- holdAttempt{operationID: req.GetOperationId(), response: committed}
	<-ctx.Done()
	s.canceled <- ctx.Err()

	return nil, status.FromContextError(ctx.Err()).Err()
}

func (s *abortHoldInventory) ResolveHoldOutcome(ctx context.Context, req *inventoryv1.ResolveHoldOutcomeRequest) (*inventoryv1.ResolveHoldOutcomeResponse, error) {
	s.resolved <- req.GetOperationId()

	return s.SeatInventoryServiceServer.ResolveHoldOutcome(ctx, req)
}

func (s *abortHoldInventory) ConfirmSeat(ctx context.Context, req *inventoryv1.ConfirmSeatRequest) (*inventoryv1.ConfirmSeatResponse, error) {
	s.confirmed <- req.GetHoldId()

	return s.SeatInventoryServiceServer.ConfirmSeat(ctx, req)
}

func receiveCancellationSignal[T any](t *testing.T, ctx context.Context, name string, result <-chan T) T {
	t.Helper()

	select {
	case got := <-result:
		return got
	case <-ctx.Done():
		t.Fatalf("waiting for %s: %v", name, ctx.Err())
		var zero T

		return zero
	}
}

func cancellationGraphRequest(t *testing.T, ctx context.Context, url, query string) *http.Request {
	t.Helper()

	body, err := json.Marshal(map[string]string{"query": query})
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/graphql", strings.NewReader(string(body)))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")

	return request
}

func readCancellationGraphResponse(t *testing.T, server *httptest.Server, req *http.Request, data any) {
	t.Helper()

	res, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var result struct {
		Data   json.RawMessage
		Errors []json.RawMessage
	}
	if err := json.NewDecoder(res.Body).Decode(&result); err != nil || len(result.Errors) != 0 || res.StatusCode != http.StatusOK {
		t.Fatalf("GraphQL HTTP %d: %s %v", res.StatusCode, result.Errors, err)
	}
	if err := json.Unmarshal(result.Data, data); err != nil {
		t.Fatal(err)
	}
}
