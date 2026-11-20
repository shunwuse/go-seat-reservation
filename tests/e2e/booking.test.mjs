import assert from "node:assert/strict";
import { on } from "node:events";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";

const base = process.env.E2E_GATEWAY_URL;
const hold = `mutation($input: HoldSeatInput!) { holdSeat(input: $input) { id seatId state } }`;
const confirm = `mutation($input: ConfirmReservationInput!) { confirmReservation(input: $input) { id state } }`;
const release = `mutation($input: ReleaseHoldInput!) { releaseHold(input: $input) { id state } }`;
const join = `mutation($input: JoinWaitlistInput!) { joinWaitlist(input: $input) { id seatId state position } }`;
const leave = `mutation($input: LeaveWaitlistInput!) { leaveWaitlist(input: $input) { id state position } }`;
const query = `query($session: ID!, $customer: ID) {
  session(id: $session, customerId: $customer) {
    seats { id state }
    reservations { id seatId state }
    waitlist { id seatId state position }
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

async function snapshot(customer, session = "demo") {
  const result = await graphQL(query, { customer, session });
  assert.equal(result.errors, undefined, JSON.stringify(result.errors));
  return result.data.session;
}

function observer(t, sessionId = "demo", timeout = 15_000) {
  const address = new URL("/ws", base);
  address.searchParams.set("sessionId", sessionId);
  address.protocol = address.protocol === "https:" ? "wss:" : "ws:";
  const socket = new WebSocket(address);
  const messages = on(socket, "message", { close: ["close"], signal: AbortSignal.timeout(timeout) });
  // Fail a wait instead of silently waiting for a transport that never opened.
  socket.addEventListener("error", () => socket.close());
  let received = 0;
  socket.addEventListener("message", () => { received++; });
  const close = () => {
    void messages.return();
    socket.close();
  };
  t.after(close);

  return {
    close,
    count: () => received,
    sees(seatID, state) {
      return afterChange(undefined, map => map.seats.find(seat => seat.id === seatID)?.state === state);
    },
    afterChange,
  };

  async function afterChange(customer, matches) {
    while (true) {
      const next = await messages.next();
      assert.equal(next.done, false, "socket closed before the expected snapshot");
      const [event] = next.value;
      if (JSON.parse(event.data).type !== "seatMapChanged") continue;
      if (matches(await snapshot(customer, sessionId))) return;
    }
  }
}

test("waitlist offers stay FIFO across a race with a direct hold", {
  skip: !base && "set E2E_GATEWAY_URL to a fresh demo stack", timeout: 25_000,
}, async t => {
  const seatId = "A12";
  const sessionId = "demo";
  const owner = "e2e-queue-owner";
  const first = "e2e-queue-first";
  const second = "e2e-queue-second";
  const third = "e2e-queue-third";
  const withdrawn = "e2e-queue-withdrawn";
  const watcher = observer(t);
  await watcher.sees(seatId, "AVAILABLE");

  const original = await graphQL(hold, { input: { sessionId, seatId, customerId: owner } });
  assert.equal(original.errors, undefined, JSON.stringify(original.errors));
  await watcher.sees(seatId, "HELD");

  async function enroll(customerId, position) {
    const result = await graphQL(join, { input: { sessionId, seatId, customerId } });
    assert.equal(result.errors, undefined, JSON.stringify(result.errors));
    assert.equal(result.data.joinWaitlist.state, "WAITING");
    assert.equal(result.data.joinWaitlist.position, position);
    return result.data.joinWaitlist.id;
  }

  const firstID = await enroll(first, 1);
  const leavingID = await enroll(withdrawn, 2);
  const secondID = await enroll(second, 3);
  const thirdID = await enroll(third, 4);
  const left = await graphQL(leave, { input: { entryId: leavingID, customerId: withdrawn } });
  assert.deepEqual(left.data?.leaveWaitlist, { id: leavingID, state: "WITHDRAWN", position: null });
  await watcher.afterChange(second, view => view.waitlist[0]?.id === secondID && view.waitlist[0]?.position === 2);
  assert.equal((await snapshot()).waitlist, null);
  assert.deepEqual((await snapshot("walk-in")).waitlist, []);
  const otherSession = await snapshot(first, "evening");
  assert.deepEqual(otherSession.waitlist, []);

  async function releaseFor(reservationId, customerId) {
    const result = await graphQL(release, { input: { reservationId, customerId } });
    assert.equal(result.errors, undefined, JSON.stringify(result.errors));
  }

  const [racingHold] = await Promise.all([
    graphQL(hold, { input: { sessionId, seatId, customerId: "walk-in" } }),
    releaseFor(original.data.holdSeat.id, owner),
  ]);
  assert.equal(racingHold.errors?.[0]?.extensions?.code, "CONFLICT");
  await watcher.afterChange(first, view =>
    view.waitlist[0]?.state === "OFFERED" && view.waitlist[0]?.position === null &&
    view.reservations[0]?.id === firstID && view.reservations[0]?.state === "HELD"
  );
  const next = (await snapshot(second)).waitlist[0];
  assert.equal(next?.state, "WAITING");
  assert.equal(next?.position, 1);
  await releaseFor(firstID, first);
  await watcher.afterChange(second, view =>
    view.waitlist[0]?.state === "OFFERED" && view.reservations[0]?.id === secondID && view.reservations[0]?.state === "HELD"
  );

  const confirmed = await graphQL(confirm, { input: { reservationId: secondID, customerId: second } });
  assert.equal(confirmed.data?.confirmReservation.state, "CONFIRMED");
  await watcher.afterChange(third, view =>
    view.waitlist[0]?.id === thirdID && view.waitlist[0]?.state === "CLOSED" && view.waitlist[0]?.position === null
  );
  assert.deepEqual((await snapshot(third)).reservations, []);
  assert.deepEqual((await snapshot(withdrawn)).reservations, []);
});

test("queues are independent across seats and across sessions", {
  skip: !base && "set E2E_GATEWAY_URL to a fresh demo stack", timeout: 25_000,
}, async t => {
  const owner = "e2e-multi-owner";
  const waiter = "e2e-multi-waiter";
  const matinee = observer(t, "demo");
  const evening = observer(t, "evening");
  await Promise.all([matinee.sees("B13", "AVAILABLE"), evening.sees("B13", "AVAILABLE")]);

  async function mutate(document, field, input) {
    const result = await graphQL(document, { input });
    assert.equal(result.errors, undefined, JSON.stringify(result.errors));
    return result.data[field];
  }

  async function setup(sessionId, seatId) {
    const original = await mutate(hold, "holdSeat", { sessionId, seatId, customerId: owner });
    const entry = await mutate(join, "joinWaitlist", { sessionId, seatId, customerId: waiter });
    assert.equal(entry.state, "WAITING");
    return { original, entry };
  }

  const first = await setup("demo", "B13");
  const second = await setup("demo", "B14");
  const other = await setup("evening", "B13");
  assert.deepEqual((await snapshot(waiter)).waitlist.map(e => e.id), [first.entry.id, second.entry.id]);
  assert.deepEqual((await snapshot(waiter, "evening")).waitlist.map(e => e.id), [other.entry.id]);

  // A queue on one seat must not block a direct hold on another.
  await mutate(hold, "holdSeat", { sessionId: "demo", seatId: "B15", customerId: owner });
  const closing = await mutate(join, "joinWaitlist", {
    sessionId: "demo", seatId: "B13", customerId: "e2e-multi-last",
  });

  // B13 in Matinee is still held; B14 in Matinee and B13 in Evening can both advance.
  await Promise.all([second, other].map(({ original }) => mutate(release, "releaseHold", {
    reservationId: original.id, customerId: owner,
  })));
  function hasOffer(view, id) {
    return view.waitlist.some(e => e.id === id && e.state === "OFFERED") &&
      view.reservations.some(r => r.id === id && r.state === "HELD");
  }
  await Promise.all([
    matinee.afterChange(waiter, view => hasOffer(view, second.entry.id)),
    evening.afterChange(waiter, view => hasOffer(view, other.entry.id)),
  ]);
  assert.equal((await snapshot(waiter)).waitlist[0].state, "WAITING");

  await mutate(confirm, "confirmReservation", { reservationId: first.original.id, customerId: owner });
  await matinee.afterChange("e2e-multi-last", view =>
    view.waitlist.some(e => e.id === closing.id && e.state === "CLOSED")
  );
  assert.ok(hasOffer(await snapshot(waiter), second.entry.id));
  assert.ok(hasOffer(await snapshot(waiter, "evening"), other.entry.id));
});

test("competing holds, confirmation, and reconnect through the full stack", {
  skip: !base && "set E2E_GATEWAY_URL to a fresh demo stack", timeout: 25_000,
}, async t => {
  const start = await snapshot();
  for (const id of ["A11", "A14"]) {
    assert.equal(start.seats.find(seat => seat.id === id)?.state, "AVAILABLE", "use a fresh demo stack");
  }

  const alice = observer(t);
  const bob = observer(t);
  await Promise.all([alice.sees("A14", "AVAILABLE"), bob.sees("A14", "AVAILABLE")]);
  const customers = ["e2e-alice", "e2e-bob"];
  const results = await Promise.all(customers.map(customerId => graphQL(hold, {
    input: { sessionId: "demo", seatId: "A14", customerId },
  })));
  const won = results.findIndex(result => result.data?.holdSeat);
  assert.notEqual(won, -1, JSON.stringify(results));
  assert.equal(results[1 - won].errors?.[0]?.extensions?.code, "CONFLICT");
  const winningHold = results[won].data.holdSeat;
  assert.equal(winningHold.state, "HELD");
  await Promise.all([alice.sees("A14", "HELD"), bob.sees("A14", "HELD")]);
  assert.deepEqual((await snapshot(customers[1 - won])).reservations, []);

  const confirmed = await graphQL(confirm, {
    input: { reservationId: winningHold.id, customerId: customers[won] },
  });
  assert.equal(confirmed.errors, undefined, JSON.stringify(confirmed.errors));
  assert.equal(confirmed.data.confirmReservation.state, "CONFIRMED");
  await Promise.all([alice.sees("A14", "BOOKED"), bob.sees("A14", "BOOKED")]);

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

test("the same seat and customer are isolated across sessions", {
  skip: !base && "set E2E_GATEWAY_URL to a fresh demo stack", timeout: 25_000,
}, async t => {
  const catalog = await graphQL(`{ sessions { id name } }`);
  assert.deepEqual(catalog.data?.sessions, [{ id: "demo", name: "Matinee" }, { id: "evening", name: "Evening" }]);

  const customerId = "e2e-session-customer";
  const seatId = "B12";
  const matinee = observer(t, "demo");
  const evening = observer(t, "evening");
  await Promise.all([matinee.sees(seatId, "AVAILABLE"), evening.sees(seatId, "AVAILABLE")]);

  const eveningBefore = evening.count();
  const first = await graphQL(hold, { input: { sessionId: "demo", seatId, customerId } });
  assert.equal(first.errors, undefined, JSON.stringify(first.errors));
  await matinee.sees(seatId, "HELD");
  await delay(1200);
  assert.equal(evening.count(), eveningBefore, "matinee hold notified evening clients");

  const untouched = await snapshot(customerId, "evening");
  assert.equal(untouched.seats.find(seat => seat.id === seatId)?.state, "AVAILABLE");
  assert.deepEqual(untouched.reservations, []);

  const second = await graphQL(hold, { input: { sessionId: "evening", seatId, customerId } });
  assert.equal(second.errors, undefined, JSON.stringify(second.errors));
  await evening.sees(seatId, "HELD");
  const firstID = first.data.holdSeat.id;
  const secondID = second.data.holdSeat.id;
  assert.notEqual(firstID, secondID);

  const released = await graphQL(release, { input: { reservationId: firstID, customerId } });
  assert.equal(released.errors, undefined, JSON.stringify(released.errors));
  await matinee.sees(seatId, "AVAILABLE");
  // The seat write and the reservation write can each invalidate this snapshot.
  await delay(150);

  const matineeBefore = matinee.count();
  const confirmed = await graphQL(confirm, { input: { reservationId: secondID, customerId } });
  assert.equal(confirmed.errors, undefined, JSON.stringify(confirmed.errors));
  await evening.sees(seatId, "BOOKED");
  await delay(1200);
  assert.equal(matinee.count(), matineeBefore, "evening confirmation notified matinee clients");

  const [firstView, secondView] = await Promise.all([snapshot(customerId, "demo"), snapshot(customerId, "evening")]);
  assert.equal(firstView.seats.find(seat => seat.id === seatId)?.state, "AVAILABLE");
  assert.equal(secondView.seats.find(seat => seat.id === seatId)?.state, "BOOKED");
  assert.deepEqual(firstView.reservations, [{ id: firstID, seatId, state: "RELEASED" }]);
  assert.deepEqual(secondView.reservations, [{ id: secondID, seatId, state: "CONFIRMED" }]);
});

test("an idle hold expiry reaches the browser without a seat map request", {
  skip: !base && "set E2E_GATEWAY_URL to a fresh demo stack", timeout: 45_000,
}, async t => {
  const sessionId = "evening";
  const seatId = "F18";
  const watcher = observer(t, sessionId, 40_000);
  await watcher.sees(seatId, "AVAILABLE");

  const result = await graphQL(hold, { input: { sessionId, seatId, customerId: "e2e-expiry" } });
  assert.equal(result.errors, undefined, JSON.stringify(result.errors));
  await watcher.sees(seatId, "HELD");

  // The observer does not fetch unless it receives an invalidation.
  await watcher.sees(seatId, "AVAILABLE");
});
