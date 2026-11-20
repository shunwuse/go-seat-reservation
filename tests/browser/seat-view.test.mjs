import assert from "node:assert/strict";
import test from "node:test";

import { buildSeatViews, countdown } from "../../internal/gateway/web/seat-view.mjs";

const now = Date.parse("2026-11-21T14:00:00Z");
const expiresAt = "2026-11-21T14:00:30Z";
const hold = { id: "offer", seatId: "A12", state: "HELD", expiresAt };

function view(state, reservations = [], waitlist = []) {
  return buildSeatViews([{ id: "A12", state }], reservations, waitlist, now)[0];
}

test("open seats can be held and another customer's hold can be queued", () => {
  assert.deepEqual(view("AVAILABLE").actions, [{ kind: "hold", id: "A12" }]);
  assert.deepEqual(view("HELD").actions, [{ kind: "join", id: "A12" }]);
  assert.deepEqual(view("HELD", [{ ...hold, seatId: "A13" }]).actions, [{ kind: "join", id: "A12" }]);
});

test("holds expose both actions and only matching offers get a label", () => {
  const expected = { id: "A12", tone: "your-hold", status: "Your hold", expiresAt, offer: false,
    actions: [{ kind: "confirm", id: "offer" }, { kind: "release", id: "offer" }] };
  const unrelatedOffer = [{ id: "old-offer", seatId: "A12", state: "OFFERED" }];
  assert.deepEqual(view("HELD", [hold], unrelatedOffer), expected);
  assert.deepEqual(view("HELD", [hold], [{ id: "offer", seatId: "A12", state: "OFFERED" }]), {
    ...expected, offer: true,
  });
});

test("an expired or released hold does not make someone else's seat look like mine", () => {
  for (const record of [{ ...hold, expiresAt: new Date(now).toISOString() }, { ...hold, state: "RELEASED" }]) {
    const tile = view("HELD", [record]);
    assert.equal(tile.status, "Held");
    assert.deepEqual(tile.actions, [{ kind: "join", id: "A12" }]);
  }
});

test("waiting remains actionable while Inventory briefly reports the seat available", () => {
  const waitlist = [{ id: "waiting", seatId: "A12", state: "WAITING" }];
  for (const state of ["HELD", "AVAILABLE"]) {
    const tile = view(state, [], waitlist);
    assert.equal(tile.status, "In queue");
    assert.deepEqual(tile.actions, [{ kind: "leave", id: "waiting" }]);
  }
  assert.deepEqual(view("BOOKED", [], waitlist).actions, []);
  assert.equal(view("HELD", [], [{ ...waitlist[0], state: "WITHDRAWN" }]).status, "Held");
});

test("waiting tiles show only their own position, without losing the leave action", () => {
  const entry = { id: "waiting", seatId: "A12", state: "WAITING", position: 3 };
  const tile = view("HELD", [], [entry]);
  assert.equal(tile.status, "In queue · #3");
  assert.deepEqual(tile.actions, [{ kind: "leave", id: "waiting" }]);
  assert.equal(view("HELD", [], [{ ...entry, position: 2 }]).status, "In queue · #2");
  assert.equal(view("HELD", [], [{ ...entry, state: "OFFERED" }]).status, "Held");
});

test("only the current customer's confirmation marks a seat as their booking", () => {
  assert.equal(view("BOOKED").status, "Booked");
  assert.equal(view("BOOKED", [hold]).status, "Booked");
  const booked = view("BOOKED", [{ ...hold, state: "CONFIRMED" }]);
  assert.equal(booked.status, "Your booking");
  assert.equal(booked.tone, "your-booking");
  assert.notEqual(booked.tone, view("HELD").tone);
  assert.notEqual(booked.tone, view("HELD", [hold]).tone);
});

test("countdown keeps the last partial second and ends at expiry", () => {
  assert.equal(countdown(expiresAt, now), "0:30");
  assert.equal(countdown(expiresAt, now + 29_999), "0:01");
  assert.equal(countdown(expiresAt, now + 30_000), null);
});
