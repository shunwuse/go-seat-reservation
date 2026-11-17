const sessionId = "demo";
const seats = document.querySelector("#seats");
const status = document.querySelector("#status");
const refreshButton = document.querySelector("#refresh");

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
    return seat;
  }));
}

async function refresh() {
  refreshButton.disabled = true;
  try {
    const data = await graphQL("query($id: ID!) { session(id: $id) { seats { id state } } }", { id: sessionId });
    renderSeats(data.session.seats);
    status.textContent = "Seat map is up to date.";
  } catch (error) {
    status.textContent = error.message;
  } finally {
    refreshButton.disabled = false;
  }
}

refreshButton.addEventListener("click", refresh);
refresh();
