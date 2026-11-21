import assert from "node:assert/strict";
import test from "node:test";
import { connectSeatUpdates } from "../../internal/gateway/web/live.mjs";

function harness() {
  const sockets = [];
  const timers = new Map();
  let nextTimer = 0;

  class Socket extends EventTarget {
    constructor(url, protocol) {
      super();
      this.url = url.href;
      this.protocol = protocol;
      this.sent = [];
      sockets.push(this);
    }
    send(data) { this.sent.push(JSON.parse(data)); }
    open() { this.dispatchEvent(new Event("open")); }
    close() { this.dispatchEvent(new Event("close")); }
    message(data) { this.dispatchEvent(new MessageEvent("message", { data })); }
  }

  return {
    sockets,
    timers,
    options: {
      pageURL: "https://example.test/",
      Socket,
      schedule(callback, delay) {
        const id = ++nextTimer;
        timers.set(id, { callback, delay });
        return id;
      },
      cancel(id) { timers.delete(id); },
    },
    runNext(expectedDelay) {
      assert.equal(timers.size, 1);
      const [[id, { callback, delay }]] = timers;
      assert.equal(delay, expectedDelay);
      timers.delete(id);
      callback();
    },
  };
}

const invalidation = '{"type":"seatMapChanged"}';

test("reconnect reloads the snapshot even if a change was missed", () => {
  const h = harness();
  let seatState = "HELD";
  let rendered;
  let refreshes = 0;
  const stop = connectSeatUpdates("demo", () => {
    refreshes++;
    rendered = seatState;
  }, () => {}, h.options);

  const [first] = h.sockets;
  assert.equal(first.url, "wss://example.test/ws?sessionId=demo");
  first.open();
  first.message(invalidation);
  assert.equal(rendered, "HELD");
  first.close();
  seatState = "AVAILABLE";
  first.message(invalidation); // A stale socket cannot trigger a refresh.
  assert.equal(rendered, "HELD");

  h.runNext(250);
  const second = h.sockets[1];
  second.open();
  second.message("not JSON");
  assert.equal(refreshes, 1);
  second.message(invalidation); // Initial invalidation from the replacement connection.
  assert.equal(rendered, "AVAILABLE");
  assert.equal(refreshes, 2);
  stop();
  assert.equal(h.timers.size, 0);
});

test("reconnect backs off, resets after a valid update, and cancels on stop", () => {
  const h = harness();
  const stop = connectSeatUpdates("demo", () => {}, () => {}, h.options);
  for (const delay of [250, 500, 1000, 2000, 4000, 5000, 5000]) {
    h.sockets.at(-1).close();
    h.runNext(delay);
  }
  h.sockets.at(-1).open();
  h.sockets.at(-1).message(invalidation);
  h.sockets.at(-1).close();
  assert.equal([...h.timers.values()][0].delay, 250);
  stop();
  assert.equal(h.timers.size, 0);
});

test("GraphQL waits for a subscription result, then resubscribes and refetches on reconnect", () => {
  const h = harness();
  const statuses = [];
  let refreshes = 0;
  const stop = connectSeatUpdates("evening", () => refreshes++, status => statuses.push(status), {
    ...h.options, transport: "graphql",
  });
  const next = sessionId => JSON.stringify({
    id: "seat-changes", type: "next", payload: { data: { seatChanges: { sessionId } } },
  });
  const init = socket => {
    assert.equal(socket.url, "wss://example.test/graphql");
    assert.equal(socket.protocol, "graphql-transport-ws");
    socket.open();
    assert.deepEqual(socket.sent, [{ type: "connection_init" }]);
    socket.message('{"type":"connection_ack"}');
    assert.equal(socket.sent[1].type, "subscribe");
    assert.deepEqual(socket.sent[1].payload.variables, { sessionId: "evening" });
  };
  const [first] = h.sockets;
  init(first);
  assert.equal(refreshes, 0);
  assert.equal(statuses.at(-1), "Connecting…");
  first.message('{"type":"ping","payload":{"nonce":7}}');
  assert.deepEqual(first.sent.at(-1), { type: "pong", payload: { nonce: 7 } });
  first.message(next("demo"));
  assert.equal(refreshes, 0);
  first.message(next("evening"));
  assert.equal(refreshes, 1);
  assert.equal(statuses.at(-1), "Live updates on");
  first.close();

  h.runNext(250);
  init(h.sockets[1]);
  first.message(next("evening"));
  assert.equal(refreshes, 1);
  h.sockets[1].message(next("evening"));
  assert.equal(refreshes, 2);
  stop();
  assert.equal(h.timers.size, 0);
});

test("an unacknowledged subscription reconnects with backoff", () => {
  const h = harness();
  const stop = connectSeatUpdates("demo", () => assert.fail("no subscription result"), () => {}, {
    ...h.options, transport: "graphql",
  });
  h.sockets[0].open();
  h.runNext(5000);
  h.runNext(250);
  assert.equal(h.sockets.length, 2);
  h.runNext(5000);
  assert.equal([...h.timers.values()][0].delay, 500);
  stop();
  assert.equal(h.timers.size, 0);
});
