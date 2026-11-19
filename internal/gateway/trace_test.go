package gateway_test

import (
	"context"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	inventoryv1 "example.com/seat-reservation/gen/inventory/v1"
	reservationv1 "example.com/seat-reservation/gen/reservation/v1"
	"example.com/seat-reservation/internal/gateway"
	"example.com/seat-reservation/internal/inventory"
	"example.com/seat-reservation/internal/requestlog"
	"example.com/seat-reservation/internal/reservation"
	"example.com/seat-reservation/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	tracecodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

func TestHoldTraceShowsTimeoutAndRetry(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	gatewayProvider := traceTestProvider(t, recorder, "gateway")
	reservationProvider := traceTestProvider(t, recorder, "reservation")
	inventoryProvider := traceTestProvider(t, recorder, "inventory")

	seats := &holdResponseTimeout{
		SeatInventoryServiceServer: inventory.NewServer("demo", []string{"A12"}),
		attempts:                   make(chan holdAttempt, 2),
	}
	const holdMethod = inventoryv1.SeatInventoryService_HoldSeat_FullMethodName
	const reserveMethod = reservationv1.ReservationService_CreateReservation_FullMethodName
	inventoryConn := tracedConn(t, telemetry.TraceServer(inventoryProvider, holdMethod), telemetry.TraceClient(reservationProvider, holdMethod), func(s *grpc.Server) {
		inventoryv1.RegisterSeatInventoryServiceServer(s, seats)
	})
	inventoryClient := inventoryv1.NewSeatInventoryServiceClient(inventoryConn)
	bookings := reservation.NewServer(inventoryClient)
	reservationConn := tracedConn(t, telemetry.TraceServer(reservationProvider, reserveMethod), telemetry.TraceClient(gatewayProvider, reserveMethod), func(s *grpc.Server) {
		reservationv1.RegisterReservationServiceServer(s, bookings)
	})

	logs := &requestLogBuffer{}
	resolver := gateway.NewResolver(inventoryClient, reservationv1.NewReservationServiceClient(reservationConn), nil)
	h := gateway.GraphQLHandler(resolver, requestlog.NewLogger(logs, "gateway"), gatewayProvider)
	res := loggedGraphRequest(t, h, `mutation {
		alias: holdSeat(input: {sessionId:"demo", seatId:"A12", customerId:"trace-test-alice"}) { state }
	}`, nil)
	if len(res.Errors) != 0 || string(res.Data) != `{"alias":{"state":"HELD"}}` {
		t.Fatalf("hold did not recover: %+v", res)
	}

	if seats.calls.Load() != 2 || len(seats.attempts) != 2 {
		t.Fatalf("expected two attempts; got %d", seats.calls.Load())
	}
	first, retry := <-seats.attempts, <-seats.attempts
	if first.operationID == "" || first.operationID != retry.operationID || !proto.Equal(first.response, retry.response) {
		t.Fatal("the retry did not replay the original inventory hold")
	}
	list, err := bookings.ListReservations(t.Context(), &reservationv1.ListReservationsRequest{SessionId: "demo", CustomerId: "trace-test-alice"})
	if err != nil || len(list.GetReservations()) != 1 {
		t.Fatalf("expected one reservation after the timeout and retry: %v, %v", list, err)
	}
	if query := loggedGraphRequest(t, h, `{ session(id:"demo") { seats { id } } }`, nil); len(query.Errors) != 0 {
		t.Fatalf("seat map query failed: %+v", query)
	}

	spans := awaitHoldSpans(t, recorder)
	root := spanFor(t, spans, "gateway", trace.SpanKindServer, trace.SpanID{})
	if root.Name() != "GraphQL holdSeat" || root.Status().Code == tracecodes.Error {
		t.Fatalf("unexpected root: %s, %+v", root.Name(), root.Status())
	}
	if !strings.Contains(logs.snapshot(), `"trace_id":"`+root.SpanContext().TraceID().String()+`"`) {
		t.Fatal("GraphQL request log is missing its trace ID")
	}
	t.Logf("hold trace ID: %s (request ID: %s)", root.SpanContext().TraceID(), res.ID)

	client := spanFor(t, spans, "gateway", trace.SpanKindClient, root.SpanContext().SpanID())
	server := spanFor(t, spans, "reservation", trace.SpanKindServer, client.SpanContext().SpanID())
	var attempts, failed int
	for _, span := range spans {
		if span.SpanContext().TraceID() != root.SpanContext().TraceID() {
			t.Fatal("RPC produced an unrelated trace")
		}
		if serviceName(span) != "reservation" || span.SpanKind() != trace.SpanKindClient {
			continue
		}
		attempts++
		if span.Parent().SpanID() != server.SpanContext().SpanID() {
			t.Fatal("inventory attempt is not a child of the reservation RPC")
		}
		spanFor(t, spans, "inventory", trace.SpanKindServer, span.SpanContext().SpanID())
		if span.Status().Code == tracecodes.Error {
			failed++
		}
	}
	if attempts != 2 || failed != 1 {
		t.Fatalf("trace contains %d hold attempts with %d failures; want two attempts and one failure", attempts, failed)
	}

	// grpc-go's span may describe a transport cancellation rather than the
	// deadline seen by the caller. Check the retry decision recorded by Reservation.
	for _, event := range server.Events() {
		if event.Name != "inventory.hold.attempt_failed" {
			continue
		}
		attrs := attribute.NewSet(event.Attributes...)
		code, _ := attrs.Value("grpc.status")
		attempt, _ := attrs.Value("attempt.number")
		if code.AsString() == "DeadlineExceeded" && attempt.AsInt64() == 1 {
			return
		}
	}
	t.Fatalf("Reservation trace has no deadline event for the first attempt: %v", server.Events())
}

func traceTestProvider(t *testing.T, recorder *tracetest.SpanRecorder, service string) *sdktrace.TracerProvider {
	t.Helper()

	options := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", service))),
		sdktrace.WithSpanProcessor(recorder),
	}
	if endpoint := os.Getenv("TRACING_TEST_OTLP_ENDPOINT"); endpoint != "" {
		exporter, err := otlptracegrpc.New(t.Context(), otlptracegrpc.WithEndpointURL(endpoint))
		if err != nil {
			t.Fatal(err)
		}

		options = append(options, sdktrace.WithBatcher(exporter))
	}
	provider := sdktrace.NewTracerProvider(options...)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		if err := provider.Shutdown(ctx); err != nil {
			t.Errorf("shut down trace provider: %v", err)
		}
	})

	return provider
}

func awaitHoldSpans(t *testing.T, recorder *tracetest.SpanRecorder) []sdktrace.ReadOnlySpan {
	t.Helper()

	deadline := time.Now().Add(time.Second)
	for {
		spans := recorder.Ended()
		if len(spans) == 7 {
			return spans
		}
		if len(spans) > 7 || time.Now().After(deadline) {
			t.Fatalf("got %d spans; want seven hold spans and no seat query spans", len(spans))
		}

		time.Sleep(10 * time.Millisecond)
	}
}

func spanFor(t *testing.T, spans []sdktrace.ReadOnlySpan, service string, kind trace.SpanKind, parent trace.SpanID) sdktrace.ReadOnlySpan {
	t.Helper()

	for _, span := range spans {
		if serviceName(span) == service && span.SpanKind() == kind && span.Parent().SpanID() == parent {
			return span
		}
	}
	t.Fatalf("no %s %v span with parent %s", service, kind, parent)

	return nil
}

func serviceName(span sdktrace.ReadOnlySpan) string {
	value, _ := span.Resource().Set().Value("service.name")

	return value.AsString()
}

func tracedConn(t *testing.T, serverOption grpc.ServerOption, clientOption grpc.DialOption, register func(*grpc.Server)) *grpc.ClientConn {
	t.Helper()

	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer(serverOption)
	register(server)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	conn, err := grpc.NewClient("passthrough:///test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		clientOption,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return conn
}

type holdAttempt struct {
	operationID string
	response    *inventoryv1.HoldSeatResponse
}

type holdResponseTimeout struct {
	inventoryv1.SeatInventoryServiceServer
	calls    atomic.Int32
	attempts chan holdAttempt
}

func (s *holdResponseTimeout) HoldSeat(ctx context.Context, req *inventoryv1.HoldSeatRequest) (*inventoryv1.HoldSeatResponse, error) {
	attempt := s.calls.Add(1)
	response, err := s.SeatInventoryServiceServer.HoldSeat(ctx, req)
	if err != nil {
		return nil, err
	}
	if attempt <= 2 {
		s.attempts <- holdAttempt{operationID: req.GetOperationId(), response: response}
	}
	if attempt == 1 {
		// Commit the hold but don't deliver its response before the caller's deadline.
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}

	return response, nil
}
