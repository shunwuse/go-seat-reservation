const sessionId = "demo";
const seats = document.querySelector("#seats");
const status = document.querySelector("#status");
const refreshButton = document.querySelector("#refresh");
const customer = document.querySelector("#customer");
const reservations = document.querySelector("#reservations");
const actionStatus = document.querySelector("#action-status");

const sessionQuery = `query($id: ID!, $customer: ID) {
  session(id: $id, customerId: $customer) {
    seats { id state }
    reservations { id seatId state expiresAt }
  }
}`;
const holdMutation = `mutation($input: HoldSeatInput!) {
  holdSeat(input: $input) { seatId }
}`;

customer.value = sessionStorage.getItem("customerId") ||
  "guest-" + crypto.getRandomValues(new Uint32Array(1))[0].toString(36);

let revision = 0;
let acting = false;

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

function renderSeats(records) {
  seats.replaceChildren(...records.map(({ id, state }) => {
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
    if (record.state === "HELD") detail.dataset.expiresAt = record.expiresAt;
    else detail.textContent = record.state.toLowerCase();
    row.append(detail);
    return row;
  }));
  updateCountdowns();
}

function updateCountdowns() {
  for (const item of reservations.querySelectorAll("[data-expires-at]")) {
    const seconds = Math.max(0, Math.ceil((Date.parse(item.dataset.expiresAt) - Date.now()) / 1000));
    item.textContent = seconds ? `held · ${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, "0")}` : "hold expired";
  }
}

async function holdSeat(seatId) {
  const customerId = customer.value.trim();
  if (acting || !customerId) {
    if (!customerId) actionStatus.textContent = "Enter a demo customer ID first.";
    return;
  }
  acting = true;
  actionStatus.textContent = "Holding " + seatId + "…";
  try {
    const data = await graphQL(holdMutation, { input: { sessionId, seatId, customerId } });
    actionStatus.textContent = "Held " + data.holdSeat.seatId + ".";
  } catch (error) {
    actionStatus.textContent = error.message;
  } finally {
    acting = false;
    refresh();
  }
}

async function refresh() {
  const current = ++revision;
  refreshButton.disabled = true;
  try {
    const data = await graphQL(sessionQuery, { id: sessionId, customer: customer.value.trim() || null });
    if (current !== revision) return;
    renderSeats(data.session.seats);
    renderReservations(data.session.reservations || []);
    status.textContent = "Seat map is up to date.";
  } catch (error) {
    if (current === revision) status.textContent = error.message;
  } finally {
    if (current === revision) refreshButton.disabled = false;
  }
}

customer.addEventListener("change", () => {
  sessionStorage.setItem("customerId", customer.value.trim());
  actionStatus.textContent = "";
  refresh();
});
refreshButton.addEventListener("click", refresh);
setInterval(updateCountdowns, 1000);
refresh();
