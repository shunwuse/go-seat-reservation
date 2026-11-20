import assert from "node:assert/strict";
import test from "node:test";

import { waitlistAction } from "../../internal/gateway/web/waitlist.mjs";

const now = Date.parse("2026-11-21T14:00:00Z");
const activeHold = { state: "HELD", expiresAt: "2026-11-21T14:00:30Z" };

const otherCustomersHold = {
  seatId: "A12",
  seatState: "HELD",
  customerId: "bob",
  entries: [],
  records: [{ ...activeHold, seatId: "B12" }],
};

test("allows joining a selected seat someone else holds", () => {
  const action = waitlistAction(otherCustomersHold, now);
  assert.equal(action.enabled, true);
  assert.match(action.message, /another customer holds/i);
});

test("a previous hold expiring at or before now does not block joining", () => {
  for (const expiry of ["2026-11-21T14:00:00Z", "2026-11-21T13:59:59Z"]) {
    const action = waitlistAction({
      ...otherCustomersHold,
      records: [{ seatId: "A12", state: "HELD", expiresAt: expiry }],
    }, now);
    assert.equal(action.enabled, true);
  }
});

test("a queue entry for one seat does not disable joining another", () => {
  const action = waitlistAction({
    ...otherCustomersHold,
    seatId: "F18",
    entries: [{ seatId: "A12", state: "WAITING" }],
  }, now);
  assert.equal(action.enabled, true);
});

test("explains why joining is unavailable", () => {
  const cases = [
    [{ seatState: "AVAILABLE" }, /use Hold/i],
    [{ records: [{ ...activeHold, seatId: "A12" }] }, /you already hold/i],
    [{ entries: [{ seatId: "A12", state: "WAITING" }] }, /already in the queue/i],
    [{ seatState: "BOOKED" }, /waitlist is closed/i],
    [{ customerId: "" }, /enter a demo customer ID/i],
  ];

  for (const [overrides, explanation] of cases) {
    const action = waitlistAction({ ...otherCustomersHold, ...overrides }, now);
    assert.equal(action.enabled, false);
    assert.match(action.message, explanation);
  }
});
