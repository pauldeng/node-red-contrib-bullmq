"use strict";

// Child process for the "exits by itself" shutdown test. Usage: node shutdown-child.js <port> <refused|silent|connected>
// Deploys a worker, a QueueEvents consumer and a flow producer against <port>, waits for the
// first failed connection attempt, closes every node the way Node-RED does, prints CLOSED and
// then does nothing. A close that leaves a live handle keeps this process running, and the
// parent sees that as a missing exit.
const { EventEmitter, once } = require("node:events");
const registerBullMQNodes = require("../../bull-queue");

const registered = new Map();
let server;
const RED = {
  nodes: {
    createNode(node) {
      Object.setPrototypeOf(node, EventEmitter.prototype);
      EventEmitter.call(node);
      node.id = `n${registered.size}`;
      node.status = () => {};
      node.error = () => {};
      node.send = () => {};
    },
    getNode: () => server,
    registerType: (type, constructor) => registered.set(type, constructor),
  },
};
registerBullMQNodes(RED);

async function close(node) {
  const signal = new EventEmitter();
  node
    .listeners("close")[0]
    .call(node, false, (err) => signal.emit("done", err));
  const [err] = await once(signal, "done");
  if (err) {
    throw err;
  }
}

(async () => {
  server = {};
  registered.get("bullmq-queue-server").call(server, {
    name: "exit-by-itself",
    address: "127.0.0.1",
    port: process.argv[2],
  });
  if (process.argv[3] === "connected") {
    // A worker that connected and processed a job, so BullMQ's stalled-job timer is armed. The
    // parent cuts the connection once this child reports "armed", and the first reconnect
    // attempt is the signal to close.
    const run = {};
    registered
      .get("bullmq run")
      .call(run, { queue: "q", completionMode: "immediate" });
    const processed = once(run.worker, "completed", {
      signal: AbortSignal.timeout(20000),
    });
    await processed;
    const raw = server.resources.get(run.worker);
    // events.once() would reject on the ECONNRESET "error" that the cut can emit first. Relay only
    // the "reconnecting" event through a private emitter, and keep the deadline.
    const relay = new EventEmitter();
    raw.once("reconnecting", () => relay.emit("reconnecting"));
    const reconnecting = once(relay, "reconnecting", {
      signal: AbortSignal.timeout(20000),
    });
    process.send({ type: "armed" });
    await reconnecting;
    process.disconnect();
    await close(run);
    await close(server);
    process.stdout.write("CLOSED\n");
    return;
  }
  const nodes = [];
  for (const [type, config] of [
    ["bullmq run", { queue: "q", completionMode: "immediate" }],
    ["bullmq events", { queue: "q" }],
    ["bullmq flow", { queue: "q" }],
  ]) {
    const node = {};
    registered.get(type).call(node, config);
    nodes.push(node);
  }
  // The parent says when to close: for a silent server, after it accepted the connection. For a
  // refused port the first failed attempt is the signal, and it is an event on each raw client.
  if (process.argv[3] === "refused") {
    await Promise.all(
      Array.from(server.resources.values())
        .filter((raw) => raw && raw.status === "connecting")
        .map((raw) =>
          once(raw, "error", { signal: AbortSignal.timeout(5000) }),
        ),
    );
  } else {
    await once(process, "message", { signal: AbortSignal.timeout(5000) });
  }
  // Drop the IPC channel: it would keep this process alive and hide a leaked handle.
  process.disconnect();
  await Promise.all(nodes.map(close));
  await close(server);
  process.stdout.write("CLOSED\n");
})();
