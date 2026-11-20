import { connectSeatUpdates } from "./live.mjs";
import { waitlistAction } from "./waitlist.mjs";

const sessionSelect = document.querySelector("#session");
const seats = document.querySelector("#seats");
const status = document.querySelector("#status");
const refreshButton = document.querySelector("#refresh");
const customer = document.querySelector("#customer");
const reservations = document.querySelector("#reservations");
const actionStatus = document.querySelector("#action-status");
const liveStatus = document.querySelector("#live-status");
const waitlistSection = document.querySelector("#waitlist-section");
const waitlist = document.querySelector("#waitlist");

const catalogQuery = `query { sessions { id name } }`;
const sessionQuery = `query($id: ID!, $customer: ID) {
  session(id: $id, customerId: $customer) {
    seats { id state }
    reservations { id seatId state expiresAt }
    waitlist { id seatId state }
  }
}`;
const holdMutation = `mutation($input: HoldSeatInput!) {
  holdSeat(input: $input) { seatId }
}`;
const confirmMutation = `mutation($input: ConfirmReservationInput!) {
  confirmReservation(input: $input) { seatId }
}`;
const releaseMutation = `mutation($input: ReleaseHoldInput!) {
  releaseHold(input: $input) { seatId }
}`;

const joinMutation = `mutation($input: JoinWaitlistInput!) {
  joinWaitlist(input: $input) { seatId }
}`;
const leaveMutation = `mutation($input: LeaveWaitlistInput!) {
  leaveWaitlist(input: $input) { seatId }
}`;

customer.value = sessionStorage.getItem("customerId") ||
  "guest-" + crypto.getRandomValues(new Uint32Array(1))[0].toString(36);

let sessionId = "";
let revision = 0;
let viewVersion = 0;
let acting = false;
let stopUpdates;

async function graphQL(query, variables) {
  const response = await fetch("/graphql", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ query, variables }),
  });
  const payload = await response.json();
  if (payload.errors?.length) throw new Error(payload.errors[0].message);
  if (!response.ok) throw new Error("The gateway did not accept the request.");
  return payload.data;
}

function renderSeats(seatMap, entries, records) {
  const customerId = customer.value.trim();
  const now = Date.now();

  seats.replaceChildren(...seatMap.map(({ id, state }) => {
    const seat = document.createElement("li");
    seat.className = "seat";
    seat.dataset.state = state;
    const label = document.createElement("strong");
    label.textContent = id;
    const availability = document.createElement("small");
    availability.textContent = state.toLowerCase();
    seat.append(label, availability);
    if (state === "AVAILABLE") {
      const button = document.createElement("button");
      button.type = "button";
      button.textContent = "Hold";
      button.setAttribute("aria-label", "Hold seat " + id);
      button.addEventListener("click", () => holdSeat(id));
      seat.append(button);
    } else if (state === "HELD") {
      const action = waitlistAction({ seatId: id, seatState: state, entries, records, customerId }, now);
      const button = holdAction(action.label, `${action.label} for seat ${id}`, () => joinWaitlist(id));
      button.className = "waitlist-action";
      button.disabled = !action.enabled;
      button.title = action.message;
      seat.append(button);
    }

    return seat;
  }));
}

function renderReservations(records) {
  if (records.length === 0) {
    const empty = document.createElement("li");
    empty.textContent = "No reservations yet.";
    reservations.replaceChildren(empty);
    return;
  }
  reservations.replaceChildren(...records.map(record => {
    const row = document.createElement("li");
    row.textContent = record.seatId + " · ";
    const detail = document.createElement("span");
    row.append(detail);
    if (record.state === "HELD") {
      detail.dataset.expiresAt = record.expiresAt;
      row.append(
        holdAction("Confirm", "Confirm seat " + record.seatId, () => confirmReservation(record.id)),
        holdAction("Release Hold", "Release hold for seat " + record.seatId, () => releaseHold(record.id)),
      );
    } else {
      detail.textContent = record.state.toLowerCase();
    }

    return row;
  }));
  updateCountdowns();
}

function renderWaitlist(entries) {
  waitlistSection.hidden = false;
  if (entries.length === 0) {
    const empty = document.createElement("li");
    empty.textContent = "No waitlist entries yet.";
    waitlist.replaceChildren(empty);
    return;
  }

  waitlist.replaceChildren(...entries.map(entry => {
    const row = document.createElement("li");
    row.textContent = entry.seatId + " · " + entry.state.toLowerCase();
    if (entry.state === "WAITING") {
      row.append(holdAction("Leave queue", "Leave waitlist for seat " + entry.seatId, () => leaveWaitlist(entry.id)));
    }

    return row;
  }));
}

function holdAction(label, accessibleLabel, onClick) {
  const button = document.createElement("button");
  button.type = "button";
  button.dataset.holdAction = "";
  button.textContent = label;
  button.setAttribute("aria-label", accessibleLabel);
  button.addEventListener("click", onClick);

  return button;
}

function updateCountdowns() {
  for (const item of reservations.querySelectorAll("[data-expires-at]")) {
    const seconds = Math.max(0, Math.ceil((Date.parse(item.dataset.expiresAt) - Date.now()) / 1000));
    item.textContent = seconds ? `held · ${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, "0")}` : "hold expired";

    for (const button of item.parentElement.querySelectorAll("[data-hold-action]")) {
      button.disabled = !seconds;
    }
  }
}

function holdSeat(seatId) {
  return performAction("Holding " + seatId + "…", async (customerId, sessionId) => {
    const data = await graphQL(holdMutation, { input: { sessionId, seatId, customerId } });
    return "Held " + data.holdSeat.seatId + ".";
  });
}

function confirmReservation(reservationId) {
  return performAction("Confirming the reservation…", async customerId => {
    const data = await graphQL(confirmMutation, { input: { reservationId, customerId } });
    return "Confirmed " + data.confirmReservation.seatId + ".";
  });
}

function releaseHold(reservationId) {
  return performAction("Releasing the hold…", async customerId => {
    const data = await graphQL(releaseMutation, { input: { reservationId, customerId } });

    return "Released " + data.releaseHold.seatId + ".";
  });
}

function joinWaitlist(seatId) {
  return performAction("Joining the waitlist…", async (customerId, sessionId) => {
    const data = await graphQL(joinMutation, { input: { sessionId, seatId, customerId } });

    return "Joined the waitlist for " + data.joinWaitlist.seatId + ".";
  });
}

function leaveWaitlist(entryId) {
  return performAction("Leaving the waitlist…", async customerId => {
    const data = await graphQL(leaveMutation, { input: { entryId, customerId } });

    return "Left the waitlist for " + data.leaveWaitlist.seatId + ".";
  });
}

async function performAction(pending, action) {
  const customerId = customer.value.trim();
  if (acting || !sessionId || !customerId) {
    if (!customerId) actionStatus.textContent = "Enter a demo customer ID first.";
    return;
  }

  const view = viewVersion;
  acting = true;
  actionStatus.textContent = pending;
  try {
    const message = await action(customerId, sessionId);
    if (view === viewVersion && customerId === customer.value.trim()) actionStatus.textContent = message;
  } catch (error) {
    if (view === viewVersion && customerId === customer.value.trim()) actionStatus.textContent = error.message;
  } finally {
    acting = false;
    refresh();
  }
}

async function refresh() {
  if (!sessionId) return;

  const current = ++revision;
  refreshButton.disabled = true;
  try {
    const data = await graphQL(sessionQuery, { id: sessionId, customer: customer.value.trim() || null });
    if (current !== revision) return;
    const { seats, reservations, waitlist } = data.session;
    renderSeats(seats, waitlist || [], reservations || []);
    renderReservations(reservations || []);
    renderWaitlist(waitlist || []);
    status.textContent = "Seat map is up to date.";
  } catch (error) {
    if (current === revision) status.textContent = error.message;
  } finally {
    if (current === revision) refreshButton.disabled = false;
  }
}

function watchSeatUpdates() {
  stopUpdates?.();
  stopUpdates = connectSeatUpdates(sessionId, refresh, message => { liveStatus.textContent = message; });
}

function selectSession(id) {
  if (id === sessionId) return;

  sessionId = id;
  viewVersion++;
  sessionSelect.value = id;
  sessionStorage.setItem("sessionId", id);
  seats.replaceChildren();
  reservations.replaceChildren();
  waitlist.replaceChildren();
  waitlistSection.hidden = true;
  actionStatus.textContent = "";
  status.textContent = "Loading seats…";

  watchSeatUpdates();
  refresh();
}

async function loadSessions() {
  refreshButton.disabled = true;
  try {
    const { sessions } = await graphQL(catalogQuery);
    if (sessions.length === 0) throw new Error("No sessions available.");

    sessionSelect.replaceChildren(...sessions.map(({ id, name }) => new Option(name, id)));
    const saved = sessionStorage.getItem("sessionId");
    selectSession(sessions.find(({ id }) => id === saved)?.id || sessions[0].id);
    sessionSelect.disabled = false;
  } catch (error) {
    status.textContent = error.message;
    refreshButton.disabled = false;
  }
}

sessionSelect.addEventListener("change", () => selectSession(sessionSelect.value));
customer.addEventListener("change", () => {
  viewVersion++;
  sessionStorage.setItem("customerId", customer.value.trim());
  reservations.replaceChildren();
  waitlist.replaceChildren();
  waitlistSection.hidden = true;
  for (const button of seats.querySelectorAll(".waitlist-action")) button.disabled = true;
  actionStatus.textContent = "";
  refresh();
});
refreshButton.addEventListener("click", () => sessionId ? refresh() : loadSessions());
setInterval(updateCountdowns, 1000);
window.addEventListener("pagehide", () => stopUpdates?.());
window.addEventListener("pageshow", event => {
  if (event.persisted && sessionId) watchSeatUpdates();
});
loadSessions();
