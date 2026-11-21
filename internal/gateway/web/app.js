import { connectSeatUpdates } from "./live.mjs";
import { liveTransport } from "./live-config.mjs";
import { buildSeatViews, countdown } from "./seat-view.mjs";

const sessionSelect = document.querySelector("#session");
const seats = document.querySelector("#seats");
const status = document.querySelector("#status");
const refreshButton = document.querySelector("#refresh");
const customer = document.querySelector("#customer");
const actionStatus = document.querySelector("#action-status");
const liveStatus = document.querySelector("#live-status");

const catalogQuery = `query { sessions { id name } }`;
const sessionQuery = `query($id: ID!, $customer: ID) {
  session(id: $id, customerId: $customer) {
    seats { id state }
    reservations { id seatId state expiresAt }
    waitlist { id seatId state position }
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

const seatActions = {
  hold: ["Hold", holdSeat],
  join: ["Join queue", joinWaitlist],
  leave: ["Leave queue", leaveWaitlist],
  confirm: ["Confirm", confirmReservation],
  release: ["Release", releaseHold],
};

function renderSeats(views) {
  const previouslyFocused = document.activeElement;
  const focusedTile = previouslyFocused.closest(".seat");
  seats.replaceChildren(...views.map(renderSeat));
  updateCountdowns();

  if (focusedTile) {
    const tile = document.getElementById(focusedTile.id);
    const action = tile?.querySelector(`[data-action="${previouslyFocused.dataset.action}"]`);
    (action && !action.disabled ? action : tile)?.focus({ preventScroll: true });
  }
}

function renderSeat(view) {
  const seat = document.createElement("li");
  seat.id = "seat-" + view.id;
  seat.className = "seat";
  seat.dataset.tone = view.tone;
  seat.tabIndex = -1;

  const label = document.createElement("strong");
  label.className = "seat-number";
  label.textContent = view.id;
  const state = document.createElement("span");
  state.className = "seat-state";
  state.textContent = view.status;

  const timer = document.createElement("span");
  timer.className = "seat-timer";
  if (view.expiresAt) {
    timer.dataset.expiresAt = view.expiresAt;
    if (view.offer) timer.dataset.offer = "";
  }

  const actions = document.createElement("div");
  actions.className = "seat-actions";
  actions.replaceChildren(...view.actions.map(({ kind, id }) => {
    const [text, run] = seatActions[kind];
    const button = document.createElement("button");
    button.type = "button";
    button.textContent = text;
    button.dataset.action = kind;
    button.setAttribute("aria-label", `${text} · Seat ${view.id}`);
    button.addEventListener("click", () => run(id));

    return button;
  }));

  seat.append(label, state, timer, actions);

  return seat;
}

function updateCountdowns() {
  const now = Date.now();
  let expired = false;
  for (const item of seats.querySelectorAll("[data-expires-at]")) {
    const remaining = countdown(item.dataset.expiresAt, now);
    const message = remaining ? (item.hasAttribute("data-offer") ? "Offer · " : "") + remaining : "Expired";
    if (item.textContent === message) continue;
    item.textContent = message;
    if (remaining) continue;

    expired = true;
    for (const button of item.parentElement.querySelectorAll("button")) button.disabled = true;
  }

  if (expired) refresh();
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
    renderSeats(buildSeatViews(seats, reservations || [], waitlist || []));
    status.textContent = "Seat map is up to date.";
  } catch (error) {
    if (current === revision) status.textContent = error.message;
  } finally {
    if (current === revision) refreshButton.disabled = false;
  }
}

function watchSeatUpdates() {
  stopUpdates?.();
  stopUpdates = connectSeatUpdates(sessionId, refresh, message => { liveStatus.textContent = message; }, {
    transport: liveTransport,
  });
}

function selectSession(id) {
  if (id === sessionId) return;

  sessionId = id;
  viewVersion++;
  sessionSelect.value = id;
  sessionStorage.setItem("sessionId", id);
  clearSeatView();

  watchSeatUpdates();
  refresh();
}

function clearSeatView() {
  seats.replaceChildren();
  actionStatus.textContent = "";
  status.textContent = "Loading seats…";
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
  clearSeatView();
  refresh();
});
refreshButton.addEventListener("click", () => sessionId ? refresh() : loadSessions());
setInterval(updateCountdowns, 1000);
window.addEventListener("pagehide", () => stopUpdates?.());
window.addEventListener("pageshow", event => {
  if (event.persisted && sessionId) watchSeatUpdates();
});
loadSessions();
