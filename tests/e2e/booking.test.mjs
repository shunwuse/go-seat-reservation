import assert from "node:assert/strict";
import { on } from "node:events";
import test from "node:test";

const base = process.env.E2E_GATEWAY_URL;
const hold = `mutation($input: HoldSeatInput!) { holdSeat(input: $input) { id seatId state } }`;
const confirm = `mutation($input: ConfirmReservationInput!) { confirmReservation(input: $input) { id state } }`;
const release = `mutation($input: ReleaseHoldInput!) { releaseHold(input: $input) { id state } }`;
const query = `query($customer: ID) {
  session(id: "demo", customerId: $customer) {
    seats { id state }
    reservations { id seatId state }
  }
}`;

async function graphQL(document, variables = {}) {
  const response = await fetch(new URL("/graphql", base), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ query: document, variables }),
    signal: AbortSignal.timeout(5000),
  });
  assert.equal(response.status, 200);
  return response.json();
}

async function snapshot(customer) {
  const result = await graphQL(query, { customer });
  assert.equal(result.errors, undefined, JSON.stringify(result.errors));
  return result.data.session;
}

function observer(t) {
  const address = new URL("/ws?sessionId=demo", base);
  address.protocol = address.protocol === "https:" ? "wss:" : "ws:";
  const socket = new WebSocket(address);
  const messages = on(socket, "message", { close: ["close"], signal: AbortSignal.timeout(15_000) });
  // Fail a wait instead of silently waiting for a transport that never opened.
  socket.addEventListener("error", () => socket.close());
  const close = () => {
    void messages.return();
    socket.close();
  };
  t.after(close);

  return {
    close,
    async sees(seatID, state) {
      while (true) {
        const next = await messages.next();
        assert.equal(next.done, false, `socket closed before ${seatID} became ${state}`);
        const [event] = next.value;
        if (JSON.parse(event.data).type !== "seatMapChanged") continue;
        const map = await snapshot();
        if (map.seats.find(seat => seat.id === seatID)?.state === state) return;
      }
    },
  };
}

test("competing holds, confirmation, and reconnect through the full stack", {
  skip: !base && "set E2E_GATEWAY_URL to a fresh demo stack", timeout: 25_000,
}, async t => {
  const start = await snapshot();
  for (const id of ["A11", "A12"]) {
    assert.equal(start.seats.find(seat => seat.id === id)?.state, "AVAILABLE", "use a fresh demo stack");
  }

  const alice = observer(t);
  const bob = observer(t);
  await Promise.all([alice.sees("A12", "AVAILABLE"), bob.sees("A12", "AVAILABLE")]);
  const customers = ["e2e-alice", "e2e-bob"];
  const results = await Promise.all(customers.map(customerId => graphQL(hold, {
    input: { sessionId: "demo", seatId: "A12", customerId },
  })));
  const won = results.findIndex(result => result.data?.holdSeat);
  assert.notEqual(won, -1, JSON.stringify(results));
  assert.equal(results[1 - won].errors?.[0]?.extensions?.code, "CONFLICT");
  const winningHold = results[won].data.holdSeat;
  assert.equal(winningHold.state, "HELD");
  await Promise.all([alice.sees("A12", "HELD"), bob.sees("A12", "HELD")]);
  assert.deepEqual((await snapshot(customers[1 - won])).reservations, []);

  const confirmed = await graphQL(confirm, {
    input: { reservationId: winningHold.id, customerId: customers[won] },
  });
  assert.equal(confirmed.errors, undefined, JSON.stringify(confirmed.errors));
  assert.equal(confirmed.data.confirmReservation.state, "CONFIRMED");
  await Promise.all([alice.sees("A12", "BOOKED"), bob.sees("A12", "BOOKED")]);

  bob.close();
  const offlineChange = await graphQL(hold, { input: { sessionId: "demo", seatId: "A11", customerId: "e2e-alice" } });
  assert.equal(offlineChange.errors, undefined, JSON.stringify(offlineChange.errors));
  await alice.sees("A11", "HELD");
  const reconnected = observer(t);
  await reconnected.sees("A11", "HELD");
});

test("releasing a hold notifies observers without touching a replacement", {
  skip: !base && "set E2E_GATEWAY_URL to a fresh demo stack", timeout: 25_000,
}, async t => {
  const seatId = "A13";
  const alice = "e2e-release-alice";
  const bob = "e2e-release-bob";
  const watcher = observer(t);
  await watcher.sees(seatId, "AVAILABLE");

  const first = await graphQL(hold, { input: { sessionId: "demo", seatId, customerId: alice } });
  assert.equal(first.errors, undefined, JSON.stringify(first.errors));
  await watcher.sees(seatId, "HELD");

  const reservationId = first.data.holdSeat.id;
  const wrongOwner = await graphQL(release, { input: { reservationId, customerId: bob } });
  assert.equal(wrongOwner.errors?.[0]?.extensions?.code, "NOT_FOUND");

  const releaseInput = { input: { reservationId, customerId: alice } };
  const released = await graphQL(release, releaseInput);
  assert.equal(released.errors, undefined, JSON.stringify(released.errors));
  assert.deepEqual(released.data.releaseHold, { id: reservationId, state: "RELEASED" });
  await watcher.sees(seatId, "AVAILABLE");
  assert.deepEqual((await snapshot(alice)).reservations, [{ id: reservationId, seatId, state: "RELEASED" }]);

  const replacement = await graphQL(hold, { input: { sessionId: "demo", seatId, customerId: bob } });
  assert.equal(replacement.errors, undefined, JSON.stringify(replacement.errors));

  const replay = await graphQL(release, releaseInput);
  assert.deepEqual(replay, released);
  const booked = await graphQL(confirm, { input: { reservationId: replacement.data.holdSeat.id, customerId: bob } });
  assert.equal(booked.errors, undefined, JSON.stringify(booked.errors));
  assert.equal(booked.data.confirmReservation.state, "CONFIRMED");
  await watcher.sees(seatId, "BOOKED");
});
