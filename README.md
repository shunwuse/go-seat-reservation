# go-seat-reservation

A real-time seat reservation system for practicing WebSocket, gRPC, GraphQL, and microservice design in one Go monorepo. Two people can try to hold the same seat, but only one succeeds. Everyone watching the session sees availability change without refreshing the page.

**Status: v1 complete, with FIFO waitlists for all seats.** Docker Compose runs one replica per service by default and can scale Gateway, Inventory, and Reservation independently.

## Goals

- **WebSocket:** Build a session-scoped hub with heartbeat, bounded client queues, and reconnect handling. A slow browser must not block bookings or updates to other browsers.
- **gRPC:** Use unary RPCs for reads and commands, and server streaming for seat invalidations. Keep downstream hold retries within the caller's deadline and reuse the original operation ID.
- **GraphQL:** Use a backend for frontend (BFF) to aggregate a session, its seat map, and the current user's reservations in one query. Mutations call gRPC; resolvers do not decide who gets a seat.
- **Microservices:** Give inventory and reservations separate data ownership. Recover when an inventory operation succeeds but the reservation service times out or crashes before recording the result.

## v1 Scope

- Two fixed sessions (Matinee and Evening), each with its own seeded seat map and reservations.
- View available, held, and booked seats. Hold an available seat for a limited time, then confirm it or release it before expiry. Unconfirmed holds also expire automatically; confirmed reservations cannot be released.
- Show the current user's holds, bookings, and countdown directly on the seat map. The server, not the browser countdown, decides when a hold expires.
- Push seat-map changes to other browsers in the same session. After reconnecting, refresh the map even if some notifications were missed.
- Join or leave a queue directly from its seat. The tile shows your FIFO position while you wait. After release or expiry, the first waiting customer sees a 30-second offer on that tile and can confirm or release it there. Booking closes only that seat's queue.

Out of scope: payments, production authentication, durable notification replay, and Web3 ticket issuance. Demo customer IDs are supplied by the client; they are not authenticated identities.

## Stack

- **Runtime:** Go, one repo and one `go.mod`; a minimal browser page served by the gateway.
- **Interfaces:** `github.com/coder/websocket`; `google.golang.org/grpc` with Protobuf and Buf; `gqlgen` for GraphQL.
- **Storage:** The services can run in memory or use `pgx` with two logical databases and separate roles on one PostgreSQL instance. Each service connects only to its own database.
- **Verification:** Go tests with `bufconn`, a controllable clock for expiry, PostgreSQL integration tests, and a two-browser demo. Docker Compose for the full stack.

## Architecture & Flow

```mermaid
flowchart LR
    B["Browser: seat map"]
    G["Gateway: GraphQL BFF + WebSocket hub"]
    R["Reservation Service: reservation workflow"]
    S["Seat Inventory Service: seat availability"]
    RDB[("reservation_db")]
    SDB[("inventory_db")]

    B -->|"GraphQL: query, hold, confirm"| G
    G -->|"WebSocket: seat map changed"| B
    G -->|"gRPC unary: manage reservations"| R
    G -->|"gRPC unary: read the seat map"| S
    S -->|"gRPC stream: seat invalidations"| G
    R -->|"gRPC stream: reservation invalidations"| G
    R -->|"gRPC unary: hold, confirm, release, or offer a seat"| S
    R --- RDB
    S --- SDB
```

1. **Read:** The gateway gets the seat map from Inventory. It calls Reservation for personal data only when the query supplies a customer ID and selects the corresponding field (`reservations` or `waitlist`).
2. **Hold or confirm:** Reservation records a hold intent before calling Inventory and uses that ID for any foreground retry. Inventory atomically updates the seat and records the outcome. A Reservation worker scans incomplete intents immediately and repeats while serving requests. It can recover an existing, unexpired hold but cannot create a new one: Inventory records a no-hold outcome for an operation that never committed. A new client mutation is not an idempotent replay of a previous mutation.
3. **Notify and resync:** The gateway opens one Inventory stream per session. Inventory notifies it after seat writes and uses a timer for the next hold expiry, including holds restored at startup. The gateway also invalidates after reservation mutations finish and listens to Reservation's stream for waitlist changes and recovered holds, so a browser that read during a write can refresh its snapshot. Only browsers subscribed to that session receive the notification. A new stream or WebSocket connection triggers a fresh GraphQL snapshot rather than replaying missed events.
4. **Waitlist:** Reservation stores FIFO order separately for each session and seat. It rejects direct Hold requests for that seat while a customer is waiting. A worker checks durable queue heads on startup and retries active queues independently. Inventory atomically allocates each offer and uses the queue entry ID to replay a committed offer after a timeout or restart. Reservation commits the resulting reservation and the entry's new state together before sending a session-scoped invalidation. Notifications tell clients to refetch; they do not drive promotion.

## Project Layout

```text
cmd/inventory/           # inventory process entry point
cmd/reservation/         # reservation process entry point
cmd/gateway/             # gateway process entry point
internal/inventory/      # seat state, atomic holds, and expiry
internal/reservation/    # reservation workflow and reconciliation
internal/gateway/        # GraphQL BFF, WebSocket hub, and browser demo
proto/                   # versioned Protobuf source files
gen/                     # Go packages generated by Buf
db/                      # separate Inventory and Reservation migrations
tests/                   # browser reconnect tests and full-stack smoke test
docker-compose.yml       # gateway, both services, and PostgreSQL
```

## Build Order

1. Prove the seat rules in isolation: contention, idempotency, confirmation, and expiry.
2. Add the reservation service over gRPC; test a successful hold whose response never arrives.
3. Persist each service's state in its own database; recover a pending reservation after restart.
4. Expose the flow through GraphQL and a minimal browser page. Verify it works with a manual refresh first.
5. Add the WebSocket hub with unary polling, then replace polling with an Inventory stream and verify expiry and reconnect.
6. Run the complete stack with Docker Compose and document the demo steps.

## Quick Start

```bash
docker compose up --build
```

Open `http://localhost:8080` in two browser profiles or tabs and check that they use distinct demo customer IDs. Each session has 48 seats: rows A–F, numbered 11–18. Holds expire after 30 seconds unless confirmed. Select the same session to test contention, or different sessions to verify that the same seat number can be held independently.

Compose publishes only the Nginx entry point on the host and stores PostgreSQL data in `go-seat-reservation-db-data`. It does not automatically reuse the volume from older Compose configurations. The included database credentials and unauthenticated demo IDs are for local use only.

With the stack running, scale Gateway without restarting Inventory or Reservation:

```bash
docker compose up -d --no-deps --scale go-seat-reservation-gateway=3 go-seat-reservation-gateway
docker compose up -d --no-deps --scale go-seat-reservation-gateway=1 go-seat-reservation-gateway
```

Existing WebSockets stay with their Gateway until it stops. Browsers affected by scale-down reconnect through the same URL and refetch.

Scale Inventory independently with the same Compose project:

```bash
docker compose up -d --no-deps --scale go-seat-reservation-inventory=3 go-seat-reservation-inventory
docker compose up -d --no-deps --scale go-seat-reservation-inventory=1 go-seat-reservation-inventory
```

Scale Reservation the same way:

```bash
docker compose up -d --no-deps --scale go-seat-reservation-bookings=3 go-seat-reservation-bookings
docker compose up -d --no-deps --scale go-seat-reservation-bookings=1 go-seat-reservation-bookings
```

Inventory and Reservation each share their own PostgreSQL database across replicas. Reservation uses per-seat PostgreSQL locks to coordinate admission, promotion, and recovery; do not scale the standalone in-memory mode. Gateway clients use stable internal gRPC endpoints in Nginx, and existing streams stay with their replica until they disconnect. Requests can fail briefly while Nginx refreshes removed addresses; it does not retry the gRPC calls.

### Optional GraphQL Subscription transport

The default browser transport is `/ws`. To compare it with GraphQL Subscription, run:

```bash
docker compose -f docker-compose.yml -f compose.subscriptions.yml up --build
```

All Gateway replicas then use `graphql-transport-ws` on `/graphql` instead of `/ws`. Queries and mutations still use HTTP POST, and the subscription only signals that the snapshot should be refetched. Include the same overlay for subsequent `--scale` and `down` commands.

## Development and Verification

Without Compose, run `go run ./cmd/inventory`, `go run ./cmd/reservation`, and `go run ./cmd/gateway` in separate terminals. Both gRPC services default to in-memory storage. Set `INVENTORY_DSN` or `RESERVATION_DSN` to use a database that has that service's migrations applied in filename order.

- `buf lint`, `buf generate`: lint and regenerate Protobuf code with `protoc-gen-go` and `protoc-gen-go-grpc` on `PATH`.
- `go run github.com/99designs/gqlgen@v0.17.95 generate`: regenerate GraphQL code after a schema change.
- `go test -race ./...`: run the Go tests. Set `INVENTORY_TEST_DSN` and/or `RESERVATION_TEST_DSN` to include PostgreSQL integration tests; those accounts need permission to create their own temporary schemas.
- `node --test tests/browser/*.test.mjs`: exercise reconnect, snapshot refresh, and seat-tile states.
- `E2E_GATEWAY_URL=http://localhost:8080 node --test tests/e2e/booking.test.mjs`: run a real HTTP and WebSocket test against a **fresh, disposable Compose stack**. This changes bookings in both sessions. Set `E2E_BROWSER_UPDATES_TRANSPORT=graphql` when using the subscription overlay. Requires Node 22 or later.
- `tests/e2e/replica-scale.sh`: verify Gateway scale-up and scale-down in a disposable Compose stack. Requires Node 22+, Chrome, and Playwright; set `SEAT_SCALE_PLAYWRIGHT_MODULE` to the module's absolute path if installed outside the repo.
- `tests/e2e/replica-scale.sh inventory`: verify Inventory scaling, cross-replica contention, and Gateway watch recovery after stopping its Inventory replica. Uses real gRPC, HTTP and WebSocket in a disposable Compose stack; Chrome is not required.
- `tests/e2e/replica-scale.sh reservation`: verify Reservation scaling, cross-replica FIFO, and browser updates after stopping a watched Reservation. Uses a disposable Compose stack.
- Append `graphql` to any replica check (for example, `tests/e2e/replica-scale.sh reservation graphql`) to run it through the subscription endpoint. Omitting the transport uses `/ws`.
- `node tests/benchmark/compare.mjs`: compare polling and server streaming with installed Chrome and Playwright. It starts disposable, in-memory services and prints latency and RPC counts as JSON. Set `BENCH_PLAYWRIGHT_MODULE` to the module's absolute path if Playwright is installed outside the repo.
- `WAITLIST_BENCHMARK=1 go test -v ./internal/reservation -run '^TestWaitlistBurstPerformance$'`: with both PostgreSQL test DSNs set, measure a synchronized 96-seat expiry and compare direct Hold latency on an unqueued seat.

## Acceptance Criteria

1. **Contention:** Two users try to hold A12 at the same time. Exactly one gets the hold. Both seat maps eventually show that A12 is unavailable.
2. **Ambiguous response:** Inventory commits the hold, but its response does not reach Reservation. If the first recovery pass also fails, a later pass recovers that same unexpired hold without another restart, a duplicate, or an expiry extension. An operation with no committed hold cannot allocate a seat during recovery.
3. **Reconnect:** One browser disconnects while an unconfirmed hold expires. After reconnecting, its seat map shows the seat as available, without replaying the missed notification.
4. **Waitlist:** A direct Hold racing a release cannot jump the queue. The first waiting customer's browser shows the new hold without a manual refresh. Restarting after Inventory commits an offer preserves its original expiry and creates only one reservation.
