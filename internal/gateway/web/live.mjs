const initialDelay = 250;
const maxDelay = 5000;

export function connectSeatUpdates(sessionId, onChange, onStatus, {
  pageURL = globalThis.location.href,
  Socket = globalThis.WebSocket,
  schedule = globalThis.setTimeout,
  cancel = globalThis.clearTimeout,
} = {}) {
  const url = new URL("/ws", pageURL);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  url.searchParams.set("sessionId", sessionId);

  let socket;
  let timer;
  let stopped = false;
  let delay = initialDelay;

  function connect() {
    timer = undefined;
    if (stopped) return;

    onStatus("Connecting…");
    const current = new Socket(url);
    socket = current;
    current.addEventListener("open", () => {
      if (socket === current) onStatus("Live updates on");
    });
    current.addEventListener("message", event => {
      if (socket !== current) return;
      let message;
      try {
        message = JSON.parse(event.data);
      } catch {
        return;
      }
      if (message?.type !== "seatMapChanged") return;

      // The server sends an invalidation on every new connection; fetch a new
      // snapshot rather than trying to replay anything lost while offline.
      delay = initialDelay;
      onChange();
    });
    current.addEventListener("close", () => {
      if (socket !== current || stopped) return;
      socket = undefined;
      onStatus("Live updates offline · reconnecting");
      timer = schedule(connect, delay);
      delay = Math.min(delay * 2, maxDelay);
    });
  }

  connect();
  return () => {
    stopped = true;
    if (timer !== undefined) cancel(timer);
    const current = socket;
    socket = undefined;
    current?.close();
  };
}
