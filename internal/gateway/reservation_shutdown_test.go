//go:build unix

package gateway_test

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/inventory"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestReservationSIGTERMDrainsCommittedHoldWithWatchOpen(t *testing.T) {
	stockDSN, bookingDSN := os.Getenv("INVENTORY_TEST_DSN"), os.Getenv("RESERVATION_TEST_DSN")
	if stockDSN == "" || bookingDSN == "" {
		t.Skip("set INVENTORY_TEST_DSN and RESERVATION_TEST_DSN to run the process shutdown test")
	}
	binary := buildShutdownBinary(t, "reservation")

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	stock := newCancellationPostgresPool(t, ctx, "inventory", stockDSN)
	booking := newCancellationPostgresPool(t, ctx, "reservation", bookingDSN)
	seats, err := inventory.NewPostgresServer(ctx, stock, "demo", []string{"A12"})
	if err != nil {
		t.Fatal(err)
	}
	gate := &shutdownHoldGate{
		SeatInventoryServiceServer: seats,
		committed:                  make(chan holdAttempt, 1),
		reply:                      make(chan struct{}),
	}
	inventoryTarget := shutdownInventoryServer(t, gate)
	schema := booking.Config().ConnConfig.RuntimeParams["search_path"]
	dsn := shutdownSchemaDSN(t, bookingDSN, schema)
	victim := startReservationProcess(t, ctx, binary, dsn, inventoryTarget)
	survivor := startReservationProcess(t, ctx, binary, dsn, inventoryTarget)
	victimClient := shutdownReservationClient(t, victim.address)
	survivorClient := shutdownReservationClient(t, survivor.address)
	list := &reservationv1.ListReservationsRequest{SessionId: "demo", CustomerId: "alice"}
	for _, client := range []reservationv1.ReservationServiceClient{victimClient, survivorClient} {
		if _, err := client.ListReservations(ctx, list); err != nil {
			t.Fatalf("Reservation replica not serving before fault: %v", err)
		}
	}
	watch, err := victimClient.WatchWaitlistChanges(ctx, &reservationv1.WatchWaitlistChangesRequest{SessionId: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := watch.Recv(); err != nil {
		t.Fatalf("watch not open before shutdown: %v", err)
	}
	watchEnded := make(chan error, 1)
	go func() {
		for {
			if _, err := watch.Recv(); err != nil {
				watchEnded <- err
				return
			}
		}
	}()

	type rpcResult struct {
		value *reservationv1.CreateReservationResponse
		err   error
	}
	rpc := make(chan rpcResult, 1)
	// Pin this single mutation to the victim; the survivor never receives a retry.
	go func() {
		value, err := victimClient.CreateReservation(ctx, &reservationv1.CreateReservationRequest{
			SessionId: "demo", SeatId: "A12", CustomerId: "alice",
		})
		rpc <- rpcResult{value, err}
	}()
	original := receiveCancellationSignal(t, ctx, "committed Inventory Hold", gate.committed)
	if original.operationID == "" || original.response.GetHoldId() == "" || !original.response.GetExpiresAt().IsValid() {
		t.Fatalf("invalid committed Hold: %+v", original)
	}
	var pending, finalized bool
	if err := booking.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM reservation_hold_intents WHERE reservation_id = $1),
		EXISTS (SELECT 1 FROM reservations WHERE reservation_id = $1)`, original.operationID).Scan(&pending, &finalized); err != nil || !pending || finalized {
		t.Fatalf("fault did not hit the committed-Hold/pending-reservation boundary: pending=%t finalized=%t err=%v", pending, finalized, err)
	}
	if err := victim.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}

	// Release the response when the listener stops accepting new connections,
	// not when the process exits: an actual drain must be allowed to complete.
	waitShutdownListener(t, ctx, victim.address)
	close(gate.reply)
	result := receiveCancellationSignal(t, ctx, "original Hold RPC outcome", rpc)
	select {
	case <-victim.done:
	case <-ctx.Done():
		t.Fatalf("signaled Reservation did not exit: %v", ctx.Err())
	}
	if result.err != nil || result.value.GetReservation().GetReservationId() != original.operationID || victim.err != nil {
		t.Fatalf("original RPC did not drain cleanly: %v, %v; process exit: %v", result.value, result.err, victim.err)
	}
	if err := receiveCancellationSignal(t, ctx, "inbound watch closure", watchEnded); status.Code(err) != codes.Canceled {
		t.Fatalf("existing watch should be canceled by shutdown: %v", err)
	}
	t.Log("drained: the original RPC completed, the long-lived watch canceled, and Reservation exited cleanly")

	var visible *reservationv1.Reservation
	waitCancellationDatabase(t, ctx, "the survivor exposing one reservation", func() (bool, error) {
		response, err := survivorClient.ListReservations(ctx, list)
		if err != nil || len(response.GetReservations()) == 0 {
			return false, err
		}
		if len(response.GetReservations()) != 1 {
			t.Fatalf("survivor exposed duplicate reservations: %v", response)
		}
		visible = response.GetReservations()[0]

		return true, nil
	})
	if visible.GetReservationId() != original.operationID || visible.GetState() != reservationv1.ReservationState_RESERVATION_STATE_HELD ||
		!visible.GetExpiresAt().AsTime().Equal(original.response.GetExpiresAt().AsTime()) {
		t.Fatalf("survivor changed the original reservation ID, state, or expiry: %v", visible)
	}
	var storedHold string
	err = booking.QueryRow(ctx, `SELECT hold_id FROM reservations WHERE reservation_id = $1`, original.operationID).Scan(&storedHold)
	if err != nil || storedHold != original.response.GetHoldId() {
		t.Fatalf("survivor did not retain the Inventory Hold ID: %q, %v", storedHold, err)
	}
	var operations int
	err = stock.QueryRow(ctx, `SELECT count(*) FROM inventory_hold_operations WHERE session_id = 'demo' AND seat_id = 'A12'`).Scan(&operations)
	if err != nil || operations != 1 || gate.calls.Load() != 1 {
		t.Fatalf("expected one Hold attempt and one Inventory operation: calls=%d operations=%d err=%v", gate.calls.Load(), operations, err)
	}
	if err := booking.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM reservation_hold_intents)`).Scan(&pending); err != nil || pending {
		t.Fatalf("resolved intent still pending: %t, %v", pending, err)
	}
	t.Log("survivor exposed exactly one reservation with the original Hold ID and expiry, without retrying the mutation")
}

type shutdownHoldGate struct {
	inventoryv1.SeatInventoryServiceServer
	calls     atomic.Int32
	committed chan holdAttempt
	reply     chan struct{}
}

func (s *shutdownHoldGate) HoldSeat(ctx context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
	first := s.calls.Add(1) == 1
	response, err := s.SeatInventoryServiceServer.HoldSeat(ctx, req)
	if first && err == nil {
		s.committed <- holdAttempt{operationID: req.GetOperationId(), response: response}
		select {
		case <-s.reply:
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}

	return response, err
}

func shutdownInventoryServer(t *testing.T, service inventoryv1.SeatInventoryServiceServer) string {
	t.Helper()

	return shutdownGRPCServer(t, func(server *grpc.Server) {
		inventoryv1.RegisterSeatInventoryServiceServer(server, service)
	})
}

func shutdownGRPCServer(t *testing.T, register func(*grpc.Server)) string {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	register(server)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	return listener.Addr().String()
}

func shutdownReservationClient(t *testing.T, address string) reservationv1.ReservationServiceClient {
	t.Helper()

	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return reservationv1.NewReservationServiceClient(conn)
}

func buildShutdownBinary(t *testing.T, service string) string {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	binary := filepath.Join(t.TempDir(), service)
	build := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd/"+service)
	build.Dir = "../.."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v\n%s", service, err, out)
	}

	return binary
}

func waitShutdownListener(t *testing.T, ctx context.Context, address string) {
	t.Helper()

	waitCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	waitCancellationDatabase(t, waitCtx, "the signaled service closing its listener", func() (bool, error) {
		dialer := net.Dialer{Timeout: 25 * time.Millisecond}
		conn, err := dialer.DialContext(waitCtx, "tcp", address)
		if err == nil {
			_ = conn.Close()
		}

		return errors.Is(err, syscall.ECONNREFUSED), nil
	})
}

type shutdownProcess struct {
	cmd     *exec.Cmd
	done    chan struct{}
	err     error // Read only after done closes.
	address string
}

func startReservationProcess(t *testing.T, ctx context.Context, binary, dsn, inventoryTarget string) *shutdownProcess {
	t.Helper()

	return startShutdownProcess(t, ctx, binary, "reservation gRPC server listening on ", []string{"RESERVATION_DSN=" + dsn}, "-inventory-addr", inventoryTarget)
}

func startShutdownProcess(t *testing.T, ctx context.Context, binary, marker string, env []string, args ...string) *shutdownProcess {
	t.Helper()

	logFile, err := os.CreateTemp(t.TempDir(), "service-*.log")
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	cmd := exec.CommandContext(ctx, binary, append([]string{"-listen-addr", "127.0.0.1:0"}, args...)...)
	cmd.Env = append(cmd.Environ(), "OTEL_EXPORTER_OTLP_ENDPOINT=", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=")
	cmd.Env = append(cmd.Env, env...)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	proc := &shutdownProcess{cmd: cmd, done: make(chan struct{})}
	go func() {
		proc.err = cmd.Wait()
		close(proc.done)
	}()
	t.Cleanup(func() {
		select {
		case <-proc.done:
		default:
			_ = cmd.Process.Kill()
			<-proc.done
		}
		if t.Failed() {
			output, _ := os.ReadFile(logFile.Name())
			t.Logf("%s (%d) output:\n%s", filepath.Base(binary), cmd.Process.Pid, output)
		}
	})
	waitCancellationDatabase(t, ctx, "the service process announcing its listen address", func() (bool, error) {
		output, err := os.ReadFile(logFile.Name())
		if err != nil {
			return false, err
		}
		for _, line := range strings.Split(string(output), "\n") {
			var event struct{ Msg string }
			if json.Unmarshal([]byte(line), &event) != nil || !strings.HasPrefix(event.Msg, marker) {
				continue
			}
			proc.address = strings.TrimPrefix(event.Msg, marker)

			return true, nil
		}
		select {
		case <-proc.done:
			if proc.err == nil {
				return false, errors.New("service exited before announcing its listen address")
			}

			return false, proc.err
		default:
			return false, nil
		}
	})

	return proc
}

func shutdownSchemaDSN(t *testing.T, dsn, schema string) string {
	t.Helper()

	if !strings.HasPrefix(dsn, "postgres://") && !strings.HasPrefix(dsn, "postgresql://") {
		return dsn + " search_path=" + schema
	}
	address, err := url.Parse(dsn)
	if err != nil {
		t.Fatal("invalid Reservation test DSN")
	}
	params := address.Query()
	params.Set("search_path", schema)
	address.RawQuery = params.Encode()

	return address.String()
}
