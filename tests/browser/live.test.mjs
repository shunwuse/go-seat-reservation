import assert from "node:assert/strict";
import test from "node:test";
import { connectSeatUpdates } from "../../internal/gateway/web/live.mjs";

function harness() {
  const sockets = [];
  const timers = new Map();
  let nextTimer = 0;

  class Socket extends EventTarget {
    constructor(url) {
      super();
      this.url = url.href;
      sockets.push(this);
    }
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
