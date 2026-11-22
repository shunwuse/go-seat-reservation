import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";

const {
  SEAT_SCALE_URL: base,
  SEAT_SCALE_PROJECT: project,
  SEAT_SCALE_OVERRIDE: override,
  SEAT_SCALE_TRANSPORT: transport = "ws",
} = process.env;
assert.ok(base && override && ["ws", "graphql"].includes(transport), "run replica-scale.sh");
assert.match(project, /^go-seat-reservation-scale-check-\d+-\d+$/, "scale only the disposable Compose project");
const gateway = "go-seat-reservation-gateway";
const files = ["-f", "docker-compose.yml"];
if (transport === "graphql") files.push("-f", "compose.subscriptions.yml");
files.push("-f", override);
const docker = promisify(execFile);
async function compose(...args) {
  const { stdout } = await docker("docker", ["compose", "-p", project, ...files, ...args], { timeout: 55000 });

  return stdout.trim();
}

async function scale(count) {
  await compose("up", "--no-deps", "--no-build", "--wait", "--wait-timeout", "35", "--scale", `${gateway}=${count}`, gateway);

  return replicaAddresses(count);
}

async function replicaAddresses(count) {
  const ids = (await compose("ps", "-q", gateway)).split("\n").filter(Boolean);
  assert.equal(ids.length, count);
  const { stdout } = await docker("docker", ["inspect", "--format",
    "{{.Config.StopTimeout}} {{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}:8080", ...ids], { timeout: 5000 });
  const addresses = new Set(stdout.trim().split("\n").map(line => {
    const [seconds, address] = line.split(" ");
    assert.equal(seconds, "5", "Gateway must receive Compose's five-second stop grace period");

    return address;
  }));
  assert.equal(addresses.size, count);

  return addresses;
}

const { chromium } = await import(process.env.SEAT_SCALE_PLAYWRIGHT_MODULE || "playwright");
const browser = await chromium.launch({ channel: "chrome" });
const path = transport === "graphql" ? "/graphql" : "/ws";
const protocol = transport === "graphql" ? "graphql-transport-ws" : "";
const live = (page, text) => page.locator("#live-status").getByText(text, { exact: true });
const seat = (page, id, text) => page.locator("#seat-" + id + " .seat-state").getByText(text, { exact: true });
const selectedUpstream = header => header?.split(",").at(-1).trim();
const headerValue = (headers, name) => Object.entries(headers).find(([key]) => key.toLowerCase() === name)?.[1];

async function openObserver() {
  const context = await browser.newContext();
  await context.addInitScript(() => {
    // Keep the initial asset/snapshot requests from influencing least_conn
    // during the handshake. The same gate controls the scale-down outage.
    window.pauseSeatSockets = true;
    const Socket = window.WebSocket;
    window.WebSocket = class extends Socket {
      constructor(...args) {
        super(...args);
        if (window.pauseSeatSockets) this.close();
      }
    };
  });
  const page = await context.newPage();
  page.setDefaultTimeout(12000);
  const devtools = await context.newCDPSession(page);
  const requests = new Map();
  const sockets = [];
  devtools.on("Network.webSocketCreated", ({ requestId, url }) => requests.set(requestId, new URL(url).pathname));
  devtools.on("Network.webSocketHandshakeResponseReceived", ({ requestId, response }) => {
    if (response.status !== 101) return;
    sockets.push({
      path: requests.get(requestId),
      protocol: headerValue(response.headers, "sec-websocket-protocol") ?? "",
      upstream: selectedUpstream(headerValue(response.headers, "x-seat-gateway-upstream")),
    });
  });
  devtools.on("Network.webSocketClosed", ({ requestId }) => requests.delete(requestId));
  await devtools.send("Network.enable");
  await page.goto(base);
  for (const id of ["A11", "A12"]) {
    await seat(page, id, "Available").waitFor();
  }
  await page.evaluate(() => { window.pauseSeatSockets = false; });
  await live(page, "Live updates on").waitFor();
  assert.equal(sockets.length, 1, "expected one initial WebSocket");
  assert.equal(sockets[0].path, path);
  assert.equal(sockets[0].protocol, protocol);

  return { context, page, sockets };
}

async function waitForSurvivor(upstream) {
  // Compose can return before Nginx's cached DNS answer drops removed peers.
  // Require clean reads spanning a DNS refresh before sending a mutation.
  const deadline = Date.now() + 12000;
  let cleanSince;
  while (Date.now() < deadline) {
    try {
      const response = await fetch(new URL("/", base), { signal: AbortSignal.timeout(4000) });
      const target = response.headers.get("x-seat-gateway-upstream");
      await response.text();
      if (response.ok && target === upstream) {
        cleanSince ??= Date.now();
        if (Date.now() - cleanSince >= 2500) return;
      } else {
        cleanSince = undefined;
      }
    } catch {
      cleanSince = undefined;
    }
    await delay(300);
  }
  assert.fail(`Nginx did not converge to ${upstream}`);
}

async function hold(seatId) {
  const response = await fetch(new URL("/graphql", base), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      query: `mutation($input: HoldSeatInput!) { holdSeat(input: $input) { id state } }`,
      variables: { input: { sessionId: "demo", seatId, customerId: "scale-test-actor" } },
    }),
    signal: AbortSignal.timeout(5000),
  });
  assert.equal(response.status, 200, await response.clone().text());
  const body = await response.json();
  assert.equal(body.errors, undefined, JSON.stringify(body));
  assert.equal(body.data.holdSeat.state, "HELD");

  return selectedUpstream(response.headers.get("x-seat-gateway-upstream"));
}

try {
  const initial = await replicaAddresses(1);
  const original = await openObserver();
  const first = original.sockets[0].upstream;
  assert.ok(initial.has(first));

  const expanded = await scale(3);
  assert.ok(expanded.has(first), "scale-up must not replace the existing Gateway");
  const observers = new Map([[first, original]]);
  for (let attempt = 0; observers.size < 3 && attempt < 20; attempt++) {
    const observer = await openObserver();
    const upstream = observer.sockets[0].upstream;
    assert.ok(expanded.has(upstream), "the handshake must identify a current Gateway");
    if (observers.has(upstream)) {
      await observer.context.close();
      await delay(250);
    } else {
      observers.set(upstream, observer);
    }
  }
  assert.deepEqual(new Set(observers.keys()), expanded, "new sockets must reach all three actual replicas");
  assert.ok(expanded.has(await hold("A11")));
  await Promise.all([...observers.values()].map(async ({ page, sockets }) => {
    await seat(page, "A11", "Held").waitFor();
    assert.equal(sockets.length, 1, "scale-up must not reconnect the existing socket");
    await page.evaluate(() => { window.pauseSeatSockets = true; });
  }));
  console.log("Scale-up reached all three Gateways and kept the original socket.");

  const stoppingSince = new Date().toISOString();
  const [survivor] = await scale(1);
  const scaledDownAt = Date.now();
  // Compose removes the stopped containers. Read their exit codes from Docker's events.
  const { stdout: exits } = await docker("docker", [
    "events", "--since", stoppingSince, "--until", new Date().toISOString(),
    "--filter", "type=container", "--filter", "event=die",
    "--filter", `label=com.docker.compose.project=${project}`,
    "--filter", `label=com.docker.compose.service=${gateway}`,
    "--format", "{{.Actor.Attributes.exitCode}}",
  ], { timeout: 5000 });
  assert.deepEqual(exits.trim().split("\n"), ["0", "0"], "both removed Gateways must exit normally");
  assert.ok(observers.has(survivor), "scale-down should keep an existing replica");
  const removed = [...observers.entries()].filter(([upstream]) => upstream !== survivor);
  await Promise.all(removed.map(([, { page }]) => live(page, "Live updates offline · reconnecting").waitFor()));
  await waitForSurvivor(survivor);
  console.log(`Gateway routing verified on the survivor ${Date.now() - scaledDownAt} ms after scale-down (including the stability window).`);
  assert.equal(await hold("A12"), survivor);
  const retained = observers.get(survivor);
  await seat(retained.page, "A12", "Held").waitFor();
  assert.deepEqual(retained.sockets, [{ path, protocol, upstream: survivor }], "retained socket must not reconnect");
  await Promise.all(removed.map(async ([previous, { page, sockets }]) => {
    assert.ok(await seat(page, "A12", "Available").isVisible(), "disconnected page must miss the Hold");
    await page.evaluate(() => { window.pauseSeatSockets = false; });
    await seat(page, "A12", "Held").waitFor();
    await live(page, "Live updates on").waitFor();
    assert.deepEqual(sockets, [
      { path, protocol, upstream: previous },
      { path, protocol, upstream: survivor },
    ]);
  }));
  console.log("Scale-down preserved the surviving socket; both disconnected tabs reconnected and refetched.");
} finally {
  await browser.close();
}
