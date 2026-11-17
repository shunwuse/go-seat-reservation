export function connectSeatUpdates(sessionId, onChange, onStatus) {
  const url = new URL("/ws", location.href);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  url.searchParams.set("sessionId", sessionId);

  onStatus("Connecting…");
  const socket = new WebSocket(url);
  socket.addEventListener("open", () => onStatus("Live updates on"));
  socket.addEventListener("message", event => {
    try {
      if (JSON.parse(event.data).type === "seatMapChanged") onChange();
    } catch {
      // Unknown or malformed messages do not affect the current snapshot.
    }
  });
  socket.addEventListener("close", () => onStatus("Live updates offline"));
}
