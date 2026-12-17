const assert = require("node:assert/strict");
const { EventEmitter, once } = require("node:events");
const { setImmediate: tick } = require("node:timers/promises");
const test = require("node:test");

// Kept tests carry their reason (GOAL.md section 5) in the comment above each one: K2 a fake
// forces what a live store cannot (an event order, a rejection with no event, a readiness race,
// a synchronous construction failure); K3 a contract on the registered surface; K4 an option
// forwarded to BullMQ; K5 an input rejection before any I/O.
// Moved to the live suites (test/integration-standalone.test.js): connected, outage, recovery and
// first status, the closed node, flow retention, addBulk with its atomicity and the empty-array
// rejection, and the shared producer connection. (test/integration-postgres.test.js): the flow
// startup latch, the duplicate-failure latch and one error per runtime node.

const registerBullMQNodes = require("../bull-queue");
const {
  MINIMUM_POSTGRES_VERSION,
  RECOMMENDED_POSTGRES_VERSION,
  SchemaMigrationRequiredError,
  SchemaVersionMismatchError,
  UnsupportedPostgresVersionError,
} = require("bullmq");

// A Node-RED node signals completion through the `done` callback it is handed. The callback
// emits an event, so every call site below reads as a plain await of the done error.
async function emitInput(node, msg, send = () => {}) {
  const finished = new EventEmitter();
  const [[err]] = await Promise.all([
    once(finished, "done"),
    node.emit("input", msg, send, (doneErr) => finished.emit("done", doneErr)),
  ]);
  return err;
}

function createRED(options = {}) {
  const registered = new Map();
  return {
    registered,
    nodes: {
      createNode(node) {
        Object.setPrototypeOf(node, EventEmitter.prototype);
        EventEmitter.call(node);
        node.id = "node-under-test";
        node.status = options.status || (() => {});
        node.error = options.error || (() => {});
        node.send = () => {};
      },
      getNode() {
        return options.getNode ? options.getNode() : null;
      },
      registerType(type, constructor, options) {
        registered.set(type, { constructor, options });
      },
    },
  };
}

// Keep (K3): contract on the registered node surface.
test("registers only BullMQ v6 node types", () => {
  const RED = createRED();

  registerBullMQNodes(RED);

  assert.deepEqual(Array.from(RED.registered.keys()).sort(), [
    "bullmq cmd",
    "bullmq events",
    "bullmq flow",
    "bullmq job",
    "bullmq run",
    "bullmq-queue-server",
  ]);
});

// Keep (K3): contract on the registered node surface.
test("config node declares credential-backed secret fields", () => {
  const RED = createRED();

  registerBullMQNodes(RED);

  const configNode = RED.registered.get("bullmq-queue-server");
  assert.deepEqual(Object.keys(configNode.options.credentials).sort(), [
    "password",
    "sentinelPassword",
    "tlsCa",
    "tlsCert",
    "tlsKey",
  ]);
});

function constructRunNode(config, backend) {
  const createdOptions = [];
  const worker = new EventEmitter();
  worker.close = async function close() {};
  worker.waitUntilReady = async function waitUntilReady() {};
  worker.run = async function run() {};
  const queueConfig = {
    config: { queueName: "runcasts", backend },
    register() {},
    reportBackendFailure() {},
    createWorker(processor, options) {
      createdOptions.push(options);
      return worker;
    },
    getQueue() {
      return {};
    },
    async releaseResource() {},
    deregister(node, done) {
      done();
    },
  };
  const RED = createRED({ getNode: () => queueConfig });
  registerBullMQNodes(RED);
  const node = {};
  RED.registered.get("bullmq run").constructor.call(node, {
    queue: "queue",
    completionMode: "immediate",
    ...config,
  });
  return { createdOptions, node };
}

// Keep (K4): the autorun option forwarded to createWorker.
test("postgres run waits for readiness before starting the worker", () => {
  const options = constructRunNode({}, "postgres").createdOptions[0];
  assert.equal(options.autorun, false);
});

// Keep (K4): maxStartedAttempts and limiter forwarded to createWorker.
test("bullmq run applies only a complete positive limiter pair", () => {
  const defaults = constructRunNode({}).createdOptions[0];
  assert.equal(defaults.maxStartedAttempts, 100);
  assert.equal(defaults.limiter, undefined);
  assert.equal(
    constructRunNode({ maxStartedAttempts: "12" }).createdOptions[0]
      .maxStartedAttempts,
    12,
  );
  assert.deepEqual(
    constructRunNode({ limiterMax: "2", limiterDuration: "1000" })
      .createdOptions[0].limiter,
    { max: 2, duration: 1000 },
  );
});

// Keep (K5): input rejection that throws in the constructor, before any I/O.
test("bullmq run rejects invalid concurrency and limiter values", () => {
  const cases = [
    [{ limiterMax: "2", limiterDuration: "" }, /set together/i],
    [{ limiterMax: "", limiterDuration: "1000" }, /set together/i],
    [
      { limiterMax: "0", limiterDuration: "1000" },
      /Limiter Max.*positive integer/i,
    ],
    [
      { limiterMax: "2.5", limiterDuration: "1000" },
      /Limiter Max.*positive integer/i,
    ],
    [
      { limiterMax: "2", limiterDuration: "-1" },
      /Limiter Duration.*positive integer/i,
    ],
    [{ concurrency: "0" }, /Concurrency.*positive integer/i],
    [{ maxStartedAttempts: "0" }, /Max Started Attempts.*positive integer/i],
    [{ maxStartedAttempts: "1.5" }, /Max Started Attempts.*positive integer/i],
    [
      { completionMode: "manual", ackTimeout: "2147483648" },
      /Ack Timeout.*2147483647/,
    ],
  ];
  for (const [config, error] of cases) {
    assert.throws(() => constructRunNode(config), error);
  }
});

// Keep (K2): an event order that a live store cannot force (an error before the readiness seed lands).
test("config node keeps a live event over the memoized readiness promise", async () => {
  const RED = createRED();
  registerBullMQNodes(RED);
  const Server = RED.registered.get("bullmq-queue-server").constructor;
  const node = {};
  Server.call(node, { name: "livecasts" });

  // waitUntilReady() resolves instantly here, which is exactly what happens
  // after a successful connect: RedisQueueBackend awaits connection.client,
  // the promise built once in the constructor, and PostgresConnection memoizes
  // readyPromise the same way. It says "was ready once", never "is ready now".
  const backend = new EventEmitter();
  backend.waitUntilReady = async () => {};

  node.watchBackend(backend);
  // The datastore drops before the seed lands. The live event must win, or the
  // node paints a green "connected" during the outage it exists to surface.
  backend.emit("error", new Error("connection lost"));
  await tick();
  await tick();

  assert.equal(node.backendStatus, "disconnected");

  // And a reader attaching mid-outage sees the outage, not the stale promise.
  const seen = [];
  node.readBackendStatus((status) => seen.push(status));
  assert.deepEqual(seen, ["disconnected"]);

  // Recovery still works, through the live event.
  backend.emit("ready");
  assert.deepEqual(seen, ["disconnected", "connected"]);
});

// Keep (K2): a rejection with no event, which only the PostgreSQL bootstrap path produces and no live store can force on demand.
test("config node reports disconnected when readiness rejects with no event", async () => {
  const RED = createRED();
  registerBullMQNodes(RED);
  const Server = RED.registered.get("bullmq-queue-server").constructor;
  const node = {};
  Server.call(node, { name: "rejectcasts" });

  // PostgresConnection.bootstrap() rejects on connect, auth, migration, or
  // schema failure and emits nothing: its emitError only forwards idle-pool
  // and LISTEN errors, and only when a listener is already attached. So a
  // rejection with no event is the postgres failure path, not a corner case.
  const backend = new EventEmitter();
  backend.waitUntilReady = async () => {
    throw new Error("ECONNREFUSED");
  };

  node.watchBackend(backend);
  await tick();
  await tick();

  assert.equal(
    node.backendStatus,
    "disconnected",
    "a rejected readiness promise must not leave the node on connecting",
  );

  const seen = [];
  node.readBackendStatus((status) => seen.push(status));
  assert.deepEqual(seen, ["disconnected"]);
});

// Keep (K2): a rejection with no event and an exact one-report count (readiness race).
test("config node reports why the backend is unavailable, not just that it is", async () => {
  const errors = [];
  const RED = createRED({ error: (err) => errors.push(String(err)) });
  registerBullMQNodes(RED);
  const Server = RED.registered.get("bullmq-queue-server").constructor;
  const node = {};
  Server.call(node, { name: "whycasts" });

  // The PostgreSQL failure shape: bootstrap() rejects and emits nothing, so
  // this catch is the only place a bad password or a migration failure can
  // reach the user.
  const backend = new EventEmitter();
  backend.waitUntilReady = async () => {
    throw new Error("password authentication failed");
  };

  node.watchBackend(backend);
  await tick();
  await tick();

  assert.equal(node.backendStatus, "disconnected");
  assert.equal(errors.length, 1, "exactly one report, not one per retry");
  assert.match(errors[0], /password authentication failed/);
});

function buildConfigNode(RED, config) {
  registerBullMQNodes(RED);
  const Server = RED.registered.get("bullmq-queue-server").constructor;
  const node = {};
  Server.call(node, config);
  return node;
}

// Keep (K2): categories (version mismatch, unsupported server) that the pinned PostgreSQL container cannot produce.
test("each backend failure category gets its own actionable message", () => {
  const errors = [];
  const RED = createRED({ error: (err) => errors.push(String(err)) });
  const node = buildConfigNode(RED, { name: "categorycasts" });

  node.reportBackendFailure(new SchemaMigrationRequiredError("bullmq"));
  node.reportBackendFailure(new SchemaVersionMismatchError(3, 2));
  node.reportBackendFailure(
    new UnsupportedPostgresVersionError("12.3", MINIMUM_POSTGRES_VERSION),
  );
  node.reportBackendFailure(new Error("connect ECONNREFUSED"));

  assert.equal(errors.length, 4, "every category must report");
  assert.match(
    errors[0],
    /not initialized.*"migrate" property/s,
    "schema-migration-required must say which setting to turn on",
  );
  assert.match(
    errors[1],
    /Upgrade this Node-RED package.*schema downgrades are not supported/,
    "schema-version-mismatch must give the supported upgrade path",
  );
  assert.match(
    errors[2],
    new RegExp(
      `requires server version ${MINIMUM_POSTGRES_VERSION} or newer.*` +
        `${RECOMMENDED_POSTGRES_VERSION}\\+ recommended`,
    ),
    "unsupported-postgres-version must name the real floor, not a hardcoded one",
  );
  assert.match(
    errors[3],
    /^BullMQ backend is unavailable: connect ECONNREFUSED$/,
    "an unrecognized failure keeps today's generic message",
  );
});

// Keep (K2): needs two categories in one config node; the live suites can produce only the migration one.
test("two different backend failure categories both report", () => {
  const errors = [];
  const RED = createRED({ error: (err) => errors.push(String(err)) });
  const node = buildConfigNode(RED, { name: "twocategoriescasts" });

  node.reportBackendFailure(new SchemaMigrationRequiredError("bullmq"));
  node.reportBackendFailure(
    new UnsupportedPostgresVersionError("12.3", MINIMUM_POSTGRES_VERSION),
  );
  // A repeat of the first category must still not add a third report.
  node.reportBackendFailure(new SchemaMigrationRequiredError("bullmq"));

  assert.equal(errors.length, 2);
});

// Keep (K2): same-instance close, unobservable across a Node-RED redeploy that builds a new config node.
test("a config node's backend failure latch clears on close, so a later deploy reports again", async () => {
  const errors = [];
  const RED = createRED({ error: (err) => errors.push(String(err)) });
  const node = buildConfigNode(RED, { name: "redeploycasts" });

  node.reportBackendFailure(new SchemaMigrationRequiredError("bullmq"));
  assert.equal(errors.length, 1);

  const closeHandler = node.listeners("close")[0];
  assert.ok(closeHandler, "config node must register a close handler");
  await closeHandler.call(node, false, () => {});

  node.reportBackendFailure(new SchemaMigrationRequiredError("bullmq"));
  assert.equal(
    errors.length,
    2,
    "close must clear the latch so a redeployed node reports again",
  );
});

// BullMQ's postgres factory validates the schema name and loads the optional
// `pg` module synchronously (createPostgresBackend -> new PostgresConnection
// -> quoteSchemaName / loadPgModule), all before any resource exists. An
// invalid schema name is the one construction failure this suite can force
// for real, with no live database and no mocking of BullMQ's own module
// loading, so it stands for any construction failure: it throws out of `new
// Queue/Worker/QueueEvents/FlowProducer(...)` itself.
// Keep (K2): a synchronous construction failure (plan row); a live store cannot force it.
test("getQueue reports once and returns null on a synchronous postgres construction failure", () => {
  const errors = [];
  const RED = createRED({ error: (err) => errors.push(String(err)) });
  const node = buildConfigNode(RED, {
    name: "badschemacasts",
    backend: "postgres",
    address: "127.0.0.1",
    schema: "bad schema!",
  });

  assert.equal(
    node.getQueue(),
    null,
    "construction failed, so there is no queue to return",
  );
  assert.equal(errors.length, 1);
  assert.match(errors[0], /invalid PostgreSQL schema name/);

  // Retrying (as bullmq cmd's input handler does on every message) must not
  // pile up a second report for the same category.
  assert.equal(node.getQueue(), null);
  assert.equal(errors.length, 1);
});

// Keep (K2): a synchronous construction failure (plan row); a live store cannot force it.
test("bullmq run does not crash and shows disconnected on a synchronous postgres construction failure", () => {
  const statuses = [];
  const errors = [];
  const RED = createRED({
    error: (err) => errors.push(String(err)),
    status: (status) => statuses.push(status),
  });
  const node = buildConfigNode(RED, {
    name: "badschemarun",
    backend: "postgres",
    address: "127.0.0.1",
    schema: "bad schema!",
  });
  RED.nodes.getNode = () => node;

  const RunNode = RED.registered.get("bullmq run").constructor;
  assert.doesNotThrow(() => {
    RunNode.call({}, { queue: "server", completionMode: "immediate" });
  });

  assert.equal(errors.length, 1);
  assert.match(errors[0], /invalid PostgreSQL schema name/);
  assert.deepEqual(statuses.at(-1), {
    fill: "red",
    shape: "ring",
    text: "disconnected",
  });
});

// Keep (K2): a synchronous construction failure (plan row); a live store cannot force it.
test("bullmq cmd reports a usable error when the queue could not be built", async () => {
  const queueConfig = {
    config: { queueName: "failcasts" },
    // What getQueue() returns after a synchronous construction failure.
    getQueue: () => null,
    readBackendStatus() {
      return () => {};
    },
  };
  const RED = createRED({ getNode: () => queueConfig });
  registerBullMQNodes(RED);

  const node = {};
  RED.registered.get("bullmq cmd").constructor.call(node, { queue: "queue" });

  const err = await emitInput(node, { cmd: "add", payload: "x" });
  // Not a bare "Cannot read properties of null (reading 'add')".
  assert.match(String(err), /queue is unavailable/i);
});

// Keep (K2): a backend call held open on purpose, which a live store cannot do for moveToWait and
// rateLimit. While either awaits the backend, a second action on the same acknowledgement fails.
for (const action of ["moveToWait", "rateLimit"]) {
  test(`a second action is rejected while ${action} awaits the backend`, async () => {
    const gate = new EventEmitter();
    let processor;
    const worker = new EventEmitter();
    worker.close = async () => {};
    worker.waitUntilReady = async () => {};
    worker.run = async () => {};
    const queue = { rateLimit: () => once(gate, "go") };
    const queueConfig = {
      config: { queueName: "racecasts" },
      register() {},
      reportBackendFailure() {},
      createWorker(p) {
        processor = p;
        return worker;
      },
      getQueue: () => queue,
      async releaseResource() {},
      deregister(node, done) {
        done();
      },
    };
    const RED = createRED({ getNode: () => queueConfig });
    registerBullMQNodes(RED);
    const run = {};
    RED.registered.get("bullmq run").constructor.call(run, {
      queue: "q",
      completionMode: "manual",
      ackTimeout: 0,
    });
    const sent = [];
    run.send = (msg) => sent.push(msg);
    const jobNode = (nodeAction) => {
      const node = {};
      RED.registered
        .get("bullmq job")
        .constructor.call(node, { action: nodeAction });
      return node;
    };

    const job = {
      id: "race",
      name: "default",
      data: {},
      moveToWait: () => once(gate, "go"),
    };
    await Promise.all([
      assert.rejects(processor(job, "token")),
      (async () => {
        const [msg] = sent;
        const [first] = await Promise.all([
          emitInput(jobNode(action), { ...msg, duration: 1 }),
          (async () => {
            const second = await emitInput(jobNode("complete"), { ...msg });
            assert.match(second.message, /already being settled/);
            gate.emit("go");
          })(),
        ]);
        assert.equal(first, undefined);
      })(),
    ]);
  });
}

// Keep (K2): a startup that fails only after the node began closing, an order a live store cannot
// force. The message waiting on it must not build a producer that the close already missed.
test("bullmq flow builds no producer after its close began", async () => {
  const gate = new EventEmitter();
  const built = [];
  const released = [];
  const queueConfig = {
    config: { queueName: "flowcasts", backend: "postgres" },
    register() {},
    reportBackendFailure() {},
    createFlowProducer() {
      const producer = new EventEmitter();
      producer.waitUntilReady = async () => {
        const [err] = await once(gate, "fail");
        throw err;
      };
      built.push(producer);
      return producer;
    },
    async releaseResource(producer) {
      released.push(producer);
    },
    deregister(node, done) {
      done();
    },
  };
  const RED = createRED({ getNode: () => queueConfig });
  registerBullMQNodes(RED);
  const node = {};
  RED.registered.get("bullmq flow").constructor.call(node, { queue: "q" });

  await Promise.all([
    (async () => {
      const err = await emitInput(node, {
        payload: { name: "parent", queueName: "flowcasts", data: {} },
      });
      assert.match(err.message, /closing/);
    })(),
    (async () => {
      const closer = new EventEmitter();
      await Promise.all([
        once(closer, "done"),
        node.emit("close", true, () => closer.emit("done")),
      ]);
      gate.emit("fail", new Error("connect ECONNREFUSED"));
    })(),
  ]);
  assert.equal(built.length, 1);
  assert.deepEqual(released, built);
});

// Keep (K2): two messages wait on one failed startup at the same moment. Only one replacement
// producer may be built; the other message uses it.
test("bullmq flow builds one replacement producer for concurrent messages", async () => {
  const gate = new EventEmitter();
  const built = [];
  const queueConfig = {
    config: { queueName: "flowcasts", backend: "postgres" },
    register() {},
    reportBackendFailure() {},
    createFlowProducer() {
      const producer = new EventEmitter();
      producer.waitUntilReady =
        built.length === 0
          ? async () => {
              const [err] = await once(gate, "fail");
              throw err;
            }
          : async () => {};
      producer.add = async (tree) => ({ job: { id: "1", name: tree.name } });
      built.push(producer);
      return producer;
    },
    async releaseResource() {},
    deregister(node, done) {
      done();
    },
  };
  const RED = createRED({ getNode: () => queueConfig });
  registerBullMQNodes(RED);
  const node = {};
  RED.registered.get("bullmq flow").constructor.call(node, { queue: "q" });
  const tree = { name: "parent", queueName: "flowcasts", data: {} };
  const results = await Promise.all([
    emitInput(node, { payload: tree }),
    emitInput(node, { payload: tree }),
    gate.emit("fail", new Error("connect ECONNREFUSED")),
  ]);
  assert.deepEqual(results, [undefined, undefined, true]);
  assert.equal(built.length, 2);
});

// Keep (K2): a retired backend that emits close or error after its replacement connected, an
// order a live store cannot force. The shared status stays connected.
test("a retired backend cannot overwrite the status of its replacement", () => {
  const RED = createRED();
  registerBullMQNodes(RED);
  const Server = RED.registered.get("bullmq-queue-server").constructor;
  const node = {};
  Server.call(node, { name: "retiredcasts" });
  const retired = new EventEmitter();
  // Startups that never finish: only the events below decide the status.
  retired.waitUntilReady = () => once(new EventEmitter(), "never");
  const replacement = new EventEmitter();
  replacement.waitUntilReady = () => once(new EventEmitter(), "never");
  node.watchBackend(retired);
  node.watchBackend(replacement);
  replacement.emit("ready");
  retired.emit("close");
  retired.emit("error", new Error("late"));
  assert.equal(node.backendStatus, "connected");
});
