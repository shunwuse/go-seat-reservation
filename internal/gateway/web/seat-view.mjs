export function buildSeatViews(seats, reservations, waitlist, now = Date.now()) {
  const holds = new Map();
  const bookings = new Set();
  const waiting = new Map();
  const offers = new Set();

  for (const record of reservations) {
    if (record.state === "CONFIRMED") bookings.add(record.seatId);
    if (record.state !== "HELD" || !(Date.parse(record.expiresAt) > now)) continue;
    if (!holds.has(record.seatId) || Date.parse(record.expiresAt) > Date.parse(holds.get(record.seatId).expiresAt)) {
      holds.set(record.seatId, record);
    }
  }
  for (const entry of waitlist) {
    if (entry.state === "WAITING") waiting.set(entry.seatId, entry);
    if (entry.state === "OFFERED") offers.add(entry.id);
  }

  return seats.map(({ id, state }) => {
    if (state === "BOOKED") {
      const mine = bookings.has(id);
      return { id, tone: mine ? "your-booking" : "booked", status: mine ? "Your booking" : "Booked", actions: [] };
    }

    const hold = holds.get(id);
    if (state === "HELD" && hold) {
      return {
        id, tone: "your-hold", status: "Your hold", expiresAt: hold.expiresAt, offer: offers.has(hold.id),
        actions: [{ kind: "confirm", id: hold.id }, { kind: "release", id: hold.id }],
      };
    }

    // Inventory may briefly show AVAILABLE before the queued offer is applied.
    // The waiting customer can still leave; a direct hold would be rejected.
    const entry = waiting.get(id);
    if (entry) {
      const status = entry.position > 0 ? `In queue · #${entry.position}` : "In queue";

      return { id, tone: "queue", status, actions: [{ kind: "leave", id: entry.id }] };
    }
    if (state === "HELD") {
      return { id, tone: "held", status: "Held", actions: [{ kind: "join", id }] };
    }
    if (state === "AVAILABLE") {
      return { id, tone: "open", status: "Available", actions: [{ kind: "hold", id }] };
    }

    return { id, tone: "booked", status: "Unavailable", actions: [] };
  });
}

export function countdown(expiresAt, now = Date.now()) {
  const remaining = Date.parse(expiresAt) - now;
  if (!(remaining > 0)) return null;

  const seconds = Math.ceil(remaining / 1000);

  return `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, "0")}`;
}
