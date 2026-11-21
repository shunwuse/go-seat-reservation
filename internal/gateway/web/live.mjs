import { graphqlSocketProtocol, subscriptionProtocol } from "./graphql-live.mjs";

const initialDelay = 250;
const maxDelay = 5000;
const handshakeTimeout = 5000;

export function connectSeatUpdates(sessionId, onChange, onStatus, {
  pageURL = globalThis.location.href,
  Socket = globalThis.WebSocket,
  schedule = globalThis.setTimeout,
  cancel = globalThis.clearTimeout,
  transport = "ws",
} = {}) {
  const subscribed = transport === "graphql";
  const url = new URL(subscribed ? "/graphql" : "/ws", pageURL);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  if (!subscribed) url.searchParams.set("sessionId", sessionId);

  let socket;
  let timer;
  let handshake;
  let stopped = false;
  let delay = initialDelay;

  function stopHandshake() {
    if (handshake !== undefined) cancel(handshake);
    handshake = undefined;
  }

  function connect() {
    timer = undefined;
    if (stopped) return;

    onStatus("Connecting…");
    const current = subscribed ? new Socket(url, graphqlSocketProtocol) : new Socket(url);
    const protocol = subscribed ? subscriptionProtocol(current, sessionId) : null;
    socket = current;
    if (protocol) handshake = schedule(() => current.close(), handshakeTimeout);
    current.addEventListener("open", () => {
      if (socket !== current) return;
      if (protocol) protocol.open();
      else onStatus("Live updates on");
    });
    current.addEventListener("message", event => {
      if (socket !== current) return;
      let message;
      try {
        message = JSON.parse(event.data);
      } catch {
        return;
      }
      if (protocol ? !protocol.invalidates(message) : message?.type !== "seatMapChanged") return;
      if (handshake !== undefined) {
        stopHandshake();
        onStatus("Live updates on");
      }

      // The server sends an initial invalidation in either mode. Refetch
      // rather than replaying changes that happened while offline.
      delay = initialDelay;
      onChange();
    });
    current.addEventListener("close", () => {
      if (socket !== current || stopped) return;
      socket = undefined;
      stopHandshake();
      onStatus("Live updates offline · reconnecting");
      timer = schedule(connect, delay);
      delay = Math.min(delay * 2, maxDelay);
    });
  }

  connect();
  return () => {
    stopped = true;
    if (timer !== undefined) cancel(timer);
    stopHandshake();
    const current = socket;
    socket = undefined;
    current?.close();
  };
}
