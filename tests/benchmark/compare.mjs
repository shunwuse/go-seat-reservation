import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../../", import.meta.url));
const samples = positiveInteger("BENCH_SAMPLES", 20);
const idleSeconds = positiveInteger("BENCH_IDLE_SECONDS", 10);
const clients = positiveInteger("BENCH_CLIENTS", 3);
const restarts = positiveInteger("BENCH_RESTARTS", 3);
const order = (process.env.BENCH_ORDER || "poll,stream").split(",");
assert.deepEqual([...order].sort(), ["poll", "stream"]);
const { chromium } = await import(process.env.BENCH_PLAYWRIGHT_MODULE || "playwright");

function positiveInteger(name, fallback) {
  const count = Number(process.env[name] || fallback);
  assert.ok(Number.isSafeInteger(count) && count > 0, `${name} must be a positive integer`);
  return count;
}

// Fixed seed keeps the requested release delays identical between modes.
function releaseDelays() {
  let seed = 20261121;
  return Array.from({ length: samples }, () => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return 120 + seed % 1080;
  });
}

function percentiles(values) {
  const sorted = [...values].sort((a, b) => a - b);
  const rank = p => sorted[Math.ceil(p * sorted.length) - 1];
  return { p50: rank(0.5), p95: rank(0.95), max: sorted.at(-1) };
}

async function withFixture(binary, mode, run) {
  const child = spawn(binary, ["-mode", mode], { stdio: ["ignore", "pipe", "inherit"] });
  const exited = once(child, "exit");
  const lines = createInterface({ input: child.stdout });
  try {
    const [url] = await Promise.race([
      once(lines, "line", { signal: AbortSignal.timeout(5000) }),
      exited.then(([code]) => { throw new Error(`fixture exited before becoming ready: ${code}`); }),
    ]);
    return await run(url);
  } finally {
    child.kill();
    await exited.catch(() => {});
    lines.close();
  }
}

async function openObserver(context, url) {
  const page = await context.newPage();
  let sockets = 0;
  page.on("websocket", socket => {
    if (new URL(socket.url()).pathname === "/ws") sockets++;
  });
  await page.addInitScript(() => {
    const events = window.seatBenchEvents = [];
    new MutationObserver(() => {
      const status = document.querySelector("#seat-A12 .seat-state")?.textContent;
      if (status && events.at(-1)?.status !== status) events.push({ status, at: Date.now() });
    }).observe(document, { subtree: true, childList: true, characterData: true });
  });
  await page.goto(url);
  await page.getByText("Live updates on", { exact: true }).waitFor({ timeout: 7000 });

  return {
    page,
    sockets: () => sockets,
    async when(status, after = -1) {
      const result = await page.waitForFunction(({ status, after }) => {
        const seq = window.seatBenchEvents.findIndex((event, index) => index > after && event.status === status);
        return seq < 0 ? null : { ...window.seatBenchEvents[seq], seq };
      }, { status, after }, { polling: 10, timeout: 10000 });
      try {
        return await result.jsonValue();
      } finally {
        await result.dispose();
      }
    },
  };
}

async function call(page, path, method = "POST") {
  return page.evaluate(async ({ path, method }) => {
    const sentAt = Date.now();
    const response = await fetch(path, { method, signal: AbortSignal.timeout(5000) });
    if (!response.ok) throw new Error(`${path}: ${await response.text()}`);
    return { sentAt, value: response.status === 204 ? null : await response.json() };
  }, { path, method });
}

async function measure(browser, url, mode) {
  const context = await browser.newContext();
  try {
    const observers = await Promise.all(Array.from({ length: clients }, () => openObserver(context, url)));
    const [leader] = observers;
    const initial = await Promise.all(observers.map(observer => observer.when("Available")));
    let cursors = initial.map(event => event.seq);

    await delay(1300); // Let initial connection/refetch activity settle before counting idle traffic.
    const l0 = await call(leader.page, "/bench/reads", "GET");
    await delay(idleSeconds * 1000);
    const l1 = await call(leader.page, "/bench/reads", "GET");
    const reads = l1.value - l0.value;
    const idleWindowMs = l1.sentAt - l0.sentAt;

    async function observe(status) {
      const events = await Promise.all(observers.map((observer, i) => observer.when(status, cursors[i])));
      cursors = events.map(event => event.seq);
      return events;
    }

    async function held() {
      const { value } = await call(leader.page, "/bench/hold");
      await observe("Held");
      return value;
    }

    async function slowestAfter(mark) {
      const latency = (await observe("Available")).map(event => event.at - mark);
      assert.ok(latency.every(ms => ms >= 0), "a browser transition occurred before the measured write");
      return Math.max(...latency);
    }

    const releaseMs = [];
    for (const jitter of releaseDelays()) {
      const hold = await held();
      await delay(jitter);
      const { sentAt } = await call(leader.page, "/bench/release?hold=" + encodeURIComponent(hold));
      releaseMs.push(await slowestAfter(sentAt));
    }

    const recoveryMs = [];
    for (let i = 0; i < restarts; i++) {
      await held();
      const { value: readyAt } = await call(leader.page, "/bench/restart");
      recoveryMs.push(await slowestAfter(readyAt));
    }

    assert.ok(observers.every(observer => observer.sockets() === 1), "browser WebSocket reconnected during measurement");
    return { mode, idle: { windowMs: idleWindowMs, listSeats: reads, callsPerMinute: +(60000 * reads / idleWindowMs).toFixed(1) },
      releaseMs: { ...percentiles(releaseMs), samples: releaseMs }, recoveryMs: { ...percentiles(recoveryMs), samples: recoveryMs } };
  } finally {
    await context.close();
  }
}

const temp = await mkdtemp(join(tmpdir(), "seat-update-bench-"));
try {
  const binary = join(temp, "fixture");
  execFileSync("go", ["build", "-o", binary, "./tests/benchmark"], { cwd: root, stdio: "inherit" });
  const browser = await chromium.launch({ channel: process.env.BENCH_CHROME_CHANNEL || "chrome" });
  try {
    const results = [];
    for (const mode of order) {
      console.error(`Measuring ${mode} with ${clients} browsers, ${samples} releases and ${restarts} restarts…`);
      results.push(await withFixture(binary, mode, url => measure(browser, url, mode)));
    }
    console.log(JSON.stringify({ clients, samples, restarts, order, results }, null, 2));
  } finally {
    await browser.close();
  }
} finally {
  await rm(temp, { recursive: true, force: true });
}
