export function waitlistAction({ seatId, seatState, entries, records, customerId }, now = Date.now()) {
  if (!seatId) return { enabled: false, message: "" };
  if (!customerId) return { enabled: false, label: "Join queue", message: "Enter a demo customer ID to join." };
  const ownsActiveHold = records.some(record =>
    record.seatId === seatId && record.state === "HELD" && Date.parse(record.expiresAt) > now
  );
  if (ownsActiveHold) {
    return { enabled: false, label: "Your hold", message: "You already hold this seat. See Your reservations to confirm or release it." };
  }
  if (seatState === "BOOKED") return { enabled: false, message: "This seat is booked. The waitlist is closed." };
  if (entries.some(entry => entry.seatId === seatId && entry.state === "WAITING")) {
    return { enabled: false, label: "In queue", message: "You are already in the queue. When it is your turn, look under Your reservations." };
  }
  if (seatState === "AVAILABLE") {
    return { enabled: false, message: "This seat is available. Use Hold in the seat map instead." };
  }
  if (seatState !== "HELD") return { enabled: false, message: "Seat status is unavailable." };

  return { enabled: true, label: "Join queue", message: "Another customer holds this seat. Join to get a 30-second offer when it is your turn." };
}
