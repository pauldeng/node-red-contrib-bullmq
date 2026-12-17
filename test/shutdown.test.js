const assert = require("node:assert/strict");
const { EventEmitter, once } = require("node:events");
const net = require("node:net");
const { setTimeout: delay } = require("node:timers/promises");
const test = require("node:test");

const registerBullMQNodes = require("../bull-queue");
const { runExitChild } = require("./helpers/exit-child");

// Nothing listens on this port: every connection attempt fails immediately
// and ioredis keeps retrying, which is exactly the state a Node-RED user is
// in when Redis is down and they press Ctrl-C.
const DEAD_REDIS = {
  name: "shutdowncasts",
  address: "127.0.0.1",
  port: "6399",
};

// CLOSE_GRACE_MS is 1000ms; allow scheduler/CI overhead without permitting a
// second full grace period.
const CLOSE_DEADLINE_MS = 1500;

function createRED(options = {}) {
  const registered = new Map();
  return {
    registered,
    nodes: {
      createNode(node) {
        Object.setPrototypeOf(node, EventEmitter.prototype);
        EventEmitter.call(node);
        node.id = options.id || "node-under-test";
        node.status = options.status || (() => {});
        node.error = options.error || (() => {});
        node.send = () => {};
      },
      getNode() {
        return options.getNode ? options.getNode() : null;
      },
      registerType(type, constructor, registerOptions) {
        registered.set(type, { constructor, options: registerOptions });
      },
    },
  };
}

function buildServerNode(RED, config = DEAD_REDIS) {
  const Server = RED.registered.get("bullmq-queue-server").constructor;
  const server = {};
  Server.call(server, config);
  return server;
}

async function invokeClose(node) {
  const handler = node.listeners("close")[0];
  assert.ok(handler, "node must register a close handler");
  const signal = new EventEmitter();
  handler.call(node, false, (err) => signal.emit("done", err));
  const [err] = await once(signal, "done");
  if (err) {
    throw err;
  }
}

async function settleWithin(promise, ms) {
  async function outcome() {
    try {
      await promise;
      return "closed";
    } catch (err) {
      return "rejected";
    }
  }

  const controller = new AbortController();
  try {
    return await Promise.race([
      outcome(),
      delay(ms, "timed out", { signal: controller.signal }),
    ]);
  } finally {
    controller.abort();
  }
}

// Every test below wants the same starting state: each raw ioredis connection
// this config node tracks has actually tried to reach the dead port and
// failed. That failure is an event, so wait for it rather than guessing at a
// delay -- a guess is either flaky on a loaded machine or slower than it needs
// to be on an idle one.
async function untilConnectionsFailed(server, timeoutMs = 5000) {
  const signal = AbortSignal.timeout(timeoutMs);
  const pending = Array.from(server.resources.entries())
    .flat()
    // ioredis reports "connecting" only until the first attempt resolves. Any
    // other status against a dead port means it has already failed, and the
    // "error" for it has already been emitted.
    .filter((resource) => resource && resource.status === "connecting")
    .map((connection) => once(connection, "error", { signal }));
  await Promise.all(pending);
}

function forceCleanup(server) {
  const resources =
    server.resources instanceof Map
      ? Array.from(server.resources.entries()).flat()
      : Array.from(server.resources || []);
  for (const resource of resources) {
    try {
      if (resource.blockingConnection) {
        resource.blockingConnection.disconnect();
      }
      resource.disconnect();
    } catch {
      // best-effort cleanup so the test process can exit
    }
  }
}

// K2: a close raced against ioredis retries on a dead port; a live redeploy shows only that it finished, not the deadline.
test("bullmq-queue-server close settles promptly when Redis is unreachable", async () => {
  const RED = createRED();
  registerBullMQNodes(RED);
  const server = buildServerNode(RED);

  try {
    server.getQueue();
    await untilConnectionsFailed(server);

    const result = await settleWithin(invokeClose(server), CLOSE_DEADLINE_MS);
    assert.equal(
      result,
      "closed",
      "config node close must settle while Redis is unreachable",
    );

    // ioredis keeps reporting status "reconnecting" after a disconnect, so
    // assert the meaningful invariant instead: no reconnection attempt fires
    // after close. The default retry backoff is capped at 2000ms, so a quiet
    // 2200ms window proves the retry timer is gone and the process can exit.
    let attemptsAfterClose = 0;
    const countAttempt = () => {
      attemptsAfterClose += 1;
    };
    for (const resource of server.resources) {
      if (typeof resource.status === "string") {
        resource.on("reconnecting", countAttempt);
        resource.on("connect", countAttempt);
      }
    }
    await delay(2200); // allow-timer: proves a negative, that no reconnect fires in a window longer than the 2000 ms retry cap
    assert.equal(
      attemptsAfterClose,
      0,
      "raw Redis connections must stop reconnecting after close",
    );
  } finally {
    forceCleanup(server);
  }
});

// K2: a close raced against ioredis retries on a dead port; a live redeploy shows only that it finished, not the deadline.
test("bullmq run close settles promptly when Redis is unreachable", async () => {
  let server;
  const RED = createRED({
    getNode() {
      return server;
    },
  });
  registerBullMQNodes(RED);
  server = buildServerNode(RED);
  const RunNode = RED.registered.get("bullmq run").constructor;
  const runNode = {};

  try {
    RunNode.call(runNode, { queue: "queue", completionMode: "immediate" });
    await untilConnectionsFailed(server);

    const result = await settleWithin(invokeClose(runNode), CLOSE_DEADLINE_MS);
    assert.equal(
      result,
      "closed",
      "bullmq run close must settle while Redis is unreachable",
    );

    const serverResult = await settleWithin(
      invokeClose(server),
      CLOSE_DEADLINE_MS,
    );
    assert.equal(serverResult, "closed");
  } finally {
    forceCleanup(server);
  }
});

// K2: a close raced against ioredis retries on a dead port; a live redeploy shows only that it finished, not the deadline.
test("bullmq events close settles promptly when Redis is unreachable", async () => {
  let server;
  const RED = createRED({
    getNode() {
      return server;
    },
  });
  registerBullMQNodes(RED);
  server = buildServerNode(RED);
  const EventsNode = RED.registered.get("bullmq events").constructor;
  const eventsNode = {};

  try {
    EventsNode.call(eventsNode, { queue: "queue" });
    await untilConnectionsFailed(server);

    const result = await settleWithin(
      invokeClose(eventsNode),
      CLOSE_DEADLINE_MS,
    );
    assert.equal(
      result,
      "closed",
      "bullmq events close must settle while Redis is unreachable",
    );

    const serverResult = await settleWithin(
      invokeClose(server),
      CLOSE_DEADLINE_MS,
    );
    assert.equal(serverResult, "closed");
  } finally {
    forceCleanup(server);
  }
});

// K2: a close raced against ioredis retries on a dead port; a live redeploy shows only that it finished, not the deadline.
test("bullmq flow close settles promptly when Redis is unreachable", async () => {
  let server;
  const RED = createRED({
    getNode() {
      return server;
    },
  });
  registerBullMQNodes(RED);
  server = buildServerNode(RED);
  const FlowNode = RED.registered.get("bullmq flow").constructor;
  const flowNode = {};

  try {
    FlowNode.call(flowNode, { queue: "queue" });
    await untilConnectionsFailed(server);

    const result = await settleWithin(invokeClose(flowNode), CLOSE_DEADLINE_MS);
    assert.equal(
      result,
      "closed",
      "bullmq flow close must settle while Redis is unreachable",
    );

    const serverResult = await settleWithin(
      invokeClose(server),
      CLOSE_DEADLINE_MS,
    );
    assert.equal(serverResult, "closed");
  } finally {
    forceCleanup(server);
  }
});

// K2: the config node's internal ownership of connections that never connected; a live store sees only connected sessions.
test("runtime partial closes release raw Redis connections", async () => {
  let server;
  const RED = createRED({ getNode: () => server });
  registerBullMQNodes(RED);
  server = buildServerNode(RED);
  const runNode = {};
  const eventsNode = {};
  const flowNode = {};
  const runtimeNodes = [runNode, eventsNode, flowNode];

  try {
    RED.registered.get("bullmq run").constructor.call(runNode, {
      queue: "queue",
      completionMode: "immediate",
    });
    RED.registered
      .get("bullmq events")
      .constructor.call(eventsNode, { queue: "queue" });
    RED.registered
      .get("bullmq flow")
      .constructor.call(flowNode, { queue: "queue" });
    await untilConnectionsFailed(server);

    assert.ok(server.resources instanceof Map);
    const ownedResources = [
      {
        owner: runNode.worker,
        connection: server.resources.get(runNode.worker),
      },
      {
        owner: eventsNode.queueEvents,
        connection: server.resources.get(eventsNode.queueEvents),
      },
      {
        owner: flowNode.flowProducer,
        connection: server.resources.get(flowNode.flowProducer),
      },
    ];
    for (const { connection } of ownedResources) {
      assert.ok(connection, "factory must track the owner's raw connection");
    }

    await Promise.all(runtimeNodes.map(invokeClose));
    for (const { owner } of ownedResources) {
      assert.equal(server.resources.has(owner), false);
    }

    let attemptsAfterClose = 0;
    for (const { connection } of ownedResources) {
      connection.on("reconnecting", () => {
        attemptsAfterClose += 1;
      });
      connection.on("connect", () => {
        attemptsAfterClose += 1;
      });
    }
    await delay(2200); // allow-timer: proves a negative, that no reconnect fires in a window longer than the 2000 ms retry cap
    assert.equal(attemptsAfterClose, 0);
  } finally {
    for (const runtimeNode of runtimeNodes) {
      await settleWithin(invokeClose(runtimeNode), CLOSE_DEADLINE_MS);
    }
    await settleWithin(invokeClose(server), CLOSE_DEADLINE_MS);
    forceCleanup(server);
  }
});

// K2: close order cannot be forced live.
test("config close starts independent resource pairs concurrently", async () => {
  const RED = createRED();
  registerBullMQNodes(RED);
  const server = buildServerNode(RED);
  const started = [];
  const progress = new EventEmitter();
  // A gate remembers its release, so a close() that starts after it still passes.
  const gate = () => Object.assign(new EventEmitter(), { open: false });
  const release = (g) => {
    g.open = true;
    g.emit("open");
  };
  const ownerGate = gate();
  const connectionGate = gate();
  const resource = (name, g) => ({
    async close() {
      started.push(name);
      progress.emit("started");
      if (!g.open) {
        await once(g, "open");
      }
    },
  });
  // Resolves once `count` resources have started closing, the event each close() emits.
  async function untilStarted(count) {
    const signal = AbortSignal.timeout(5000);
    while (started.length < count) {
      await once(progress, "started", { signal });
    }
  }
  server.resources = new Map([
    [resource("owner-a", ownerGate), resource("connection-a", connectionGate)],
    [resource("owner-b", ownerGate), resource("connection-b", connectionGate)],
  ]);

  await Promise.all([
    invokeClose(server),
    (async () => {
      try {
        await untilStarted(2);
        assert.deepEqual(started.slice().sort(), ["owner-a", "owner-b"]);
        release(ownerGate);
        await untilStarted(4);
        assert.deepEqual(started.slice().sort(), [
          "connection-a",
          "connection-b",
          "owner-a",
          "owner-b",
        ]);
      } finally {
        // Always open both gates, so the close finishes even when an assertion fails.
        release(ownerGate);
        release(connectionGate);
      }
    })(),
  ]);
});

// K2: a close that exceeds its budget cannot be forced live in a deterministic way.
test("config close force-disconnects within one shutdown budget", async () => {
  const RED = createRED();
  registerBullMQNodes(RED);
  const server = buildServerNode(RED);
  const neverGate = new EventEmitter();
  const rawDisconnectCalls = [];
  const backend = Object.assign(new EventEmitter(), {
    connection: {
      _client: {
        disconnect(wait) {
          rawDisconnectCalls.push(wait);
        },
      },
    },
  });
  const owner = {
    async close() {
      // Never settles, forcing the CLOSE_GRACE_MS fallback to fire.
      await once(neverGate, "release");
    },
    getBackend() {
      return backend;
    },
  };
  const connection = { async close() {} };
  server.resources = new Map([[owner, connection]]);

  try {
    const result = await settleWithin(invokeClose(server), CLOSE_DEADLINE_MS);
    assert.equal(
      result,
      "closed",
      "config close must settle inside one bounded shutdown budget",
    );
    assert.deepEqual(rawDisconnectCalls, [false]);
  } finally {
    neverGate.emit("release");
    forceCleanup(server);
  }
});

// A rejected close is not a clean close: Redis with QUIT renamed rejects quit(), and the client
// must still be disconnected, or the socket stays open after the redeploy.
test("config close disconnects a connection whose quit() or close() rejects", async () => {
  const RED = createRED();
  registerBullMQNodes(RED);
  const server = buildServerNode(RED);
  const disconnected = [];
  const owner = {
    async close() {
      throw new Error("close failed");
    },
    getBackend() {
      return {
        connection: {
          _client: {
            disconnect() {
              disconnected.push("owner");
            },
          },
        },
      };
    },
  };
  const connection = {
    status: "ready",
    async quit() {
      throw new Error("ERR unknown command 'quit'");
    },
    disconnect() {
      disconnected.push("connection");
    },
  };
  server.resources = new Map([[owner, connection]]);
  try {
    assert.equal(
      await settleWithin(invokeClose(server), CLOSE_DEADLINE_MS),
      "closed",
    );
    assert.deepEqual(disconnected.sort(), ["connection", "owner"]);
  } finally {
    forceCleanup(server);
  }
});

// K2: a close() cut off by the budget cannot be forced live in a deterministic way for the timers (PostgreSQL stalled query).
test("config close force-disconnects both raw clients and stops the timers of a BullMQ owner", async () => {
  const RED = createRED();
  registerBullMQNodes(RED);
  const server = buildServerNode(RED);

  const neverGate = new EventEmitter();
  const rawDisconnectCalls = [];
  const fakeClient = (name) => ({
    disconnect(wait) {
      rawDisconnectCalls.push({ name, wait });
    },
  });
  const stopped = [];
  const owner = {
    async close() {
      await once(neverGate, "release");
    },
    getBackend() {
      return {
        connection: { _client: fakeClient("connection") },
        blockingConnection: { _client: fakeClient("blockingConnection") },
      };
    },
    // A Worker keeps two self-rescheduling timers. A close() that the budget cut off (a PostgreSQL
    // worker with a stalled query) never reaches the step that clears them.
    lockManager: {
      async close() {
        stopped.push("lockManager");
      },
    },
    stalledCheckStopper() {
      stopped.push("stalledChecker");
    },
  };
  const connection = { async close() {} };
  server.resources = new Map([[owner, connection]]);

  try {
    const result = await settleWithin(invokeClose(server), CLOSE_DEADLINE_MS);
    assert.equal(
      result,
      "closed",
      "config close must settle even when both close() and disconnect() hang",
    );
    assert.deepEqual(
      rawDisconnectCalls.sort((a, b) => a.name.localeCompare(b.name)),
      [
        { name: "blockingConnection", wait: false },
        { name: "connection", wait: false },
      ],
      "forceDisconnect must fall back to disconnecting the backend's raw clients",
    );
    assert.deepEqual(
      stopped.sort(),
      ["lockManager", "stalledChecker"],
      "forceDisconnect must stop the worker timers of a close() that the budget cut off",
    );
  } finally {
    neverGate.emit("release");
    forceCleanup(server);
  }
});

// K2: a leaked client socket or reconnect timer keeps a process alive, and only a separate process shows that. The child
// closes a worker, a QueueEvents consumer and a flow producer, then idles with nothing but its own handles. It must exit with
// code 0 on its own, and the parent waits for the child's close event, not for a fixed time. The wait cap is a hang detector.
// Coverage: "refused" and "silent" start with Redis unreachable, so BullMQ never arms its stalled-job timer there. The
// connected-worker case lives in test/integration-standalone.test.js, because it needs Docker. A job in flight at the cut
// (the A10 b-lock case) is covered only by the manual A10 harness.
for (const mode of ["refused", "silent"]) {
  test(`process exits by itself after nodes close against ${mode} Redis`, async () => {
    const accepted = new EventEmitter();
    const held = new Set();
    const listener = net.createServer((socket) => {
      held.add(socket);
      socket.on("error", () => {});
      accepted.emit("accepted");
    });
    listener.listen(0, "127.0.0.1");
    await once(listener, "listening");
    const port = listener.address().port;
    if (mode === "refused") {
      listener.close();
      await once(listener, "close");
    }
    await runExitChild(mode, {
      port,
      onStdio() {
        for (const socket of held) {
          socket.destroy();
        }
        if (mode === "silent") {
          listener.close();
        }
      },
      async until(child, signal) {
        if (mode === "silent") {
          // The silent server must hold the cold-start connection before the close starts.
          await once(accepted, "accepted", {
            signal,
          });
          child.send({ go: true });
        }
      },
    });
  });
}

// K2: a slow graceful close is a race window a live store cannot hold open.
test("config close lets a healthy connection finish a slow graceful close", async () => {
  const RED = createRED();
  registerBullMQNodes(RED);
  const server = buildServerNode(RED);

  // Worker.close() waits for in-flight jobs. Cutting that off after the
  // unreachable-Redis grace period would abandon a running job to the stalled
  // checker, so a connection that is actually ready gets a longer budget.
  const events = [];
  const owner = {
    async close() {
      // Comfortably past CLOSE_GRACE_MS, so the fast cap would cut it off.
      await delay(1400); // allow-timer: simulated slow graceful close, the owner's own work, not a wait
      events.push("closed");
    },
    async disconnect() {
      events.push("disconnect");
    },
    getBackend() {
      events.push("getBackend");
      return {};
    },
  };
  const connection = { status: "ready", async close() {} };
  server.resources = new Map([[owner, connection]]);

  try {
    // Deliberately not CLOSE_DEADLINE_MS: the whole point is that a graceful
    // close is allowed to run past the unreachable-Redis cap.
    const result = await settleWithin(invokeClose(server), 4000);
    assert.equal(result, "closed", "close must still settle");
    assert.deepEqual(
      events,
      ["closed"],
      "a ready connection must be allowed to close gracefully, not force-disconnected",
    );
  } finally {
    forceCleanup(server);
  }
});

// K2: an owner shape (no raw disconnect handle) that a live PostgreSQL pool does not produce on demand.
test("config close awaits a PostgreSQL owner with no raw force-disconnect handle", async () => {
  const RED = createRED();
  registerBullMQNodes(RED);
  const server = buildServerNode(RED);

  // PostgreSQL has no companion connection and no raw force-disconnect
  // handle, so its owner must get enough time for pg's own connection timeout
  // even when it never became ready; returning after the Redis-only fast
  // budget would leave the pool's pending socket alive after Node-RED called
  // close done.
  const events = [];
  const owner = {
    async close() {
      // Comfortably past CLOSE_GRACE_MS, so the fast cap would cut it off.
      await delay(1400); // allow-timer: simulated slow graceful close, the owner's own work, not a wait
      events.push("closed");
    },
    getBackend() {
      return new EventEmitter();
    },
  };
  server.resources = new Map([[owner, undefined]]);

  try {
    // Deliberately not CLOSE_DEADLINE_MS: the whole point is that a graceful
    // close is allowed to run past the unreachable-datastore cap.
    const result = await settleWithin(invokeClose(server), 4000);
    assert.equal(result, "closed", "close must still settle");
    assert.deepEqual(
      events,
      ["closed"],
      "PostgreSQL close must await its owner instead of returning with live work",
    );
  } finally {
    forceCleanup(server);
  }
});

// K2: a blackholed TCP connect is a fault Docker cannot inject.
test("ten PostgreSQL redeploys leave no pending blackhole connections", async () => {
  const sockets = new Set();
  const blackhole = net.createServer((socket) => {
    sockets.add(socket);
    socket.on("close", () => sockets.delete(socket));
    socket.on("error", () => {});
    // Consume the startup packet but never answer it. A paused server socket
    // would also postpone observing the client's FIN and make the fixture,
    // rather than pg, look leaked.
    socket.resume();
  });

  blackhole.listen(0, "127.0.0.1");
  await once(blackhole, "listening", {
    signal: AbortSignal.timeout(3000),
  });
  const port = blackhole.address().port;

  async function add(queue) {
    try {
      await queue.add("probe", {});
      return undefined;
    } catch (err) {
      return err;
    }
  }

  try {
    for (let attempt = 0; attempt < 10; attempt += 1) {
      const RED = createRED({ id: `postgres-redeploy-${attempt}` });
      registerBullMQNodes(RED);
      const server = buildServerNode(RED, {
        name: `postgres-redeploy-${attempt}`,
        backend: "postgres",
        address: "127.0.0.1",
        port: String(port),
        database: "bullmq",
        username: "bullmq",
        migrate: false,
      });
      // The first attempt outlives Redis's one-second fast budget and pins the
      // regression. The rest stay short so the ten-redeploy leak check is not
      // a ten-second test.
      server.config.postgres.connectionTimeoutMillis =
        attempt === 0 ? 1500 : 100;

      const connected = once(blackhole, "connection", {
        signal: AbortSignal.timeout(3000),
      });
      const command = add(server.getQueue());
      const [socket] = await connected;
      const socketClosed = once(socket, "close", {
        signal: AbortSignal.timeout(3000),
      });

      const closeStarted = Date.now();
      await invokeClose(server);
      const closeElapsed = Date.now() - closeStarted;
      if (attempt === 0) {
        assert.ok(
          closeElapsed >= 1250,
          `PostgreSQL close must outlive the Redis-only fast budget (took ${closeElapsed}ms)`,
        );
      }
      // pg has released its client by this point; await delivery of the remote
      // socket event as fixture cleanup before starting the next redeploy.
      await socketClosed;
      assert.ok(await command, "the producer command must reject, not hang");
      assert.equal(server.resources.size, 0);
    }
  } finally {
    for (const socket of sockets) {
      socket.destroy();
    }
    const closed = once(blackhole, "close", {
      signal: AbortSignal.timeout(3000),
    });
    blackhole.close();
    await closed;
  }

  assert.equal(sockets.size, 0);
  assert.equal(
    process
      .getActiveResourcesInfo()
      .some((type) => type === "TCPSocketWrap" || type === "TCPConnectWrap"),
    false,
    "PostgreSQL redeploys must not leave active client sockets",
  );
});
