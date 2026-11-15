# go-seat-reservation

A real-time seat reservation system for practicing WebSocket, gRPC, GraphQL, and microservice design in one Go monorepo. Two people can try to hold the same seat, but only one succeeds. Everyone watching the session sees availability change without refreshing the page.

**Status: planned.** This README describes the v1 target. The services, demo, and startup commands are not implemented yet.

## Goals

- **WebSocket:** Build a session-scoped hub with heartbeat, bounded client queues, and reconnect handling. A slow browser must not block bookings or updates to other browsers.
- **gRPC:** Use unary RPCs for reads and commands, and one server stream for inventory changes. Propagate deadlines, retry transient failures within the request budget, and make writes safe to retry with an operation ID.
- **GraphQL:** Use a backend for frontend (BFF) to aggregate a session, its seat map, and the current user's reservations in one query. Mutations call gRPC; resolvers do not decide who gets a seat.
- **Microservices:** Give inventory and reservations separate data ownership. Recover when an inventory operation succeeds but the reservation service times out or crashes before recording the result.

## v1 Scope

- One event session and one seeded seat map.
- View available, held, and booked seats. Hold an available seat for a limited time, confirm it before expiry, or let it return to the seat map when the hold expires.
- Show the current user's reservations and hold countdown. The server, not the browser countdown, decides when a hold expires.
- Push seat-map changes to other browsers in the same session. After reconnecting, refresh the map even if some notifications were missed.

Out of scope: payments, production authentication, multi-replica deployment, durable notification replay, and Web3 ticket issuance. Use demo identities to distinguish browsers locally.

## Stack

- **Runtime:** Go, one repo and one `go.mod`; a minimal browser page served by the gateway.
- **Interfaces:** `github.com/coder/websocket`; `google.golang.org/grpc` with Protobuf and Buf; `gqlgen` for GraphQL.
- **Storage:** In memory first, then one PostgreSQL instance with two logical databases and separate roles. No cross-database reads, writes, or joins.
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
    G -->|"gRPC unary: read seat map"| S
    R -->|"gRPC unary: hold or confirm a seat"| S
    S -.->|"gRPC server stream: seat changes"| G
    R --- RDB
    S --- SDB
```

1. **Read:** The gateway queries inventory for the seat map and reservations for the current user's booking state.
2. **Hold or confirm:** The gateway forwards the request and operation ID to the reservation service, which calls inventory. Inventory updates the seat atomically and is the authority on whether the hold is still valid. If the outcome is unknown after a timeout, retry or reconcile with the same operation ID.
3. **Notify and resync:** Inventory sends seat changes to the gateway, which broadcasts a `seat map changed` notification. Browsers use GraphQL to fetch the latest map. A browser reconnect triggers a refresh; when the upstream inventory stream reconnects, the gateway also prompts browsers that stayed connected to refresh. Notifications are not a history or a source of truth.

## Planned Project Layout

```text
proto/                   # versioned gRPC contracts and generated code
services/inventory/      # seat state, atomic holds, and expiry
services/reservation/    # reservation workflow and reconciliation
gateway/                 # GraphQL BFF, WebSocket hub, and browser demo
docker-compose.yml       # gateway, both services, and PostgreSQL
```

## Build Order

1. Prove the seat rules in isolation: contention, idempotency, confirmation, and expiry.
2. Add the reservation service over gRPC; test a successful hold whose response never arrives.
3. Persist each service's state in its own database; recover a pending reservation after restart.
4. Expose the flow through GraphQL and a minimal browser page. Verify it works with a manual refresh first.
5. Add the inventory stream and WebSocket hub, then verify reconnect behavior.
6. Run the complete stack with Docker Compose and document the demo steps.

## Quick Start (v1 target)

```bash
docker compose up --build
```

Open `http://localhost:8080` in two browser profiles and use different demo identities.

## Acceptance Criteria

1. **Contention:** Two users try to hold A12 at the same time. Exactly one gets the hold. Both seat maps eventually show that A12 is unavailable.
2. **Ambiguous response:** Inventory commits the hold, but its response does not reach the reservation service. Retrying with the same operation ID returns the original hold without creating another one or extending its expiry.
3. **Reconnect:** One browser disconnects while an unconfirmed hold expires. After reconnecting, its seat map shows the seat as available, without replaying the missed notification.
