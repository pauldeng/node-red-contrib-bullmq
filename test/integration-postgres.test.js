// Live evidence for the PostgreSQL backend: real round trips through the Node-RED nodes against
// a real PostgreSQL container, on the real Node-RED harness (test/helpers/node-red.js). One
// container and one Node-RED child serve the whole file, and every test gets its own database
// inside that container (so "never migrated" is true per test) and its own flow, with a
// per-test id prefix.
//
// Observation: debug, status and log records, Catch nodes, and direct `pg` queries for schema
// and migration state. The one exception is the mid-job close test, which runs the nodes in
// process; see the comment on it.
const assert = require("node:assert/strict");
const { EventEmitter, on, once } = require("node:events");
const { setTimeout: sleep } = require("node:timers/promises");
const test = require("node:test");

const {
  DEFAULT_SCHEMA,
  LATEST_SCHEMA_VERSION,
  SchemaMigrationRequiredError,
} = require("bullmq");
const registerBullMQNodes = require("../bull-queue");
const { debug, fence, flow } = require("./helpers/flows");
const {
  SETUP_MS,
  createLiveSuite,
  logFence,
  proveEventsLive,
  request,
  scope,
  setupMessage,
  through,
  within,
} = require("./helpers/live");
const {
  POSTGRES_ADAPTER,
  dockerAvailable,
  postgresClient,
  startPostgres,
} = require("./helpers/stores");

const enabled = process.env.BULLMQ_INTEGRATION_POSTGRES === "1";

// Computed once, lazily, so a disabled run never even shells out to docker.
let skipReason;
if (!enabled) {
  skipReason = "set BULLMQ_INTEGRATION_POSTGRES=1 to run";
} else if (!dockerAvailable()) {
  skipReason = "Docker is not available";
}

const { liveTest } = createLiveSuite(() => startPostgres());

// A new, empty database in the shared container. The returned store points at it, so a config
// node or inspector Queue built from it never sees another test's schema.
async function freshStore(store, database) {
  const admin = postgresClient(store);
  await admin.connect();
  try {
    await admin.query(`CREATE DATABASE "${database}"`);
  } finally {
    await admin.end();
  }
  return { ...store, database };
}

// Runs `body` with a connected pg client on the store's database.
async function withClient(store, body) {
  const client = postgresClient(store);
  await client.connect();
  try {
    return await body(client);
  } finally {
    await client.end();
  }
}

// The config node's credentials travel in the deploy body, never in the flow itself.
function queueNode(store, id, name, extra = {}) {
  return {
    ...POSTGRES_ADAPTER.queueConfig(id, name, store, extra),
    credentials: POSTGRES_ADAPTER.credentials(store).queue,
  };
}

const status = (id, text) => (s, rec) => rec.id === id && s.text === text;

// bull-queue.js setDisconnected: what the editor shows, colour and shape included.
const DISCONNECTED = { fill: "red", shape: "ring", text: "disconnected" };

// The last status of node `id` between two cursors, as a plain { fill, shape, text } value.
function lastStatus(nr, id, from, until) {
  const { fill, shape, text } = nr
    .history(from, until)
    .filter((rec) => rec.kind === "status" && rec.id === id)
    .at(-1).data;
  return { fill, shape, text };
}

// manual run -> bullmq job complete -> debug `job-out`
function manualAckNodes($, queue) {
  return [
    ...through($, "cmd", { type: "bullmq cmd", queue }),
    {
      id: $("run"),
      type: "bullmq run",
      queue,
      completionMode: "manual",
      ackTimeout: 300000,
      concurrency: 1,
      wires: [[$("complete")]],
    },
    {
      id: $("complete"),
      type: "bullmq job",
      action: "complete",
      wires: [[$("job-out")]],
    },
    debug($("job-out")),
  ];
}

liveTest(
  "PostgreSQL",
  "PostgreSQL backend: manual acknowledgement round-trips a job through the Node-RED nodes",
  { skip: skipReason },
  async ({ store: shared, nr }) => {
    const store = await freshStore(shared, "manualack");
    const $ = scope("manual");
    // No schema field: leaving it unset is what proves BullMQ's own DEFAULT_SCHEMA
    // ("bullmq") is what migrate actually creates.
    await nr.deploy(
      flow(
        queueNode(store, $("queue"), "pgcasts"),
        manualAckNodes($, $("queue")),
      ),
    );

    // Armed before the add, with its own deadline from the add.
    const [completed, added] = await Promise.all([
      nr.waitFor("debug", (d) => d.id === $("job-out"), { ms: 10000 }),
      request(nr, $, "cmd", {
        cmd: "add",
        payload: "postgres manual ack payload",
        jobopts: { removeOnComplete: true },
      }),
    ]);
    assert.equal(added.payload.name, "default");
    assert.equal(completed.data.msg.payload, "postgres manual ack payload");

    // Cheapest possible proof that migrate ran and the schema option is honoured: BullMQ's
    // migrator only issues `CREATE SCHEMA IF NOT EXISTS` for the namespace it was told to
    // use, defaulting to "bullmq" when the config carries no schema at all -- exactly what
    // this flow's config node does.
    await withClient(store, async (client) => {
      const { rows } = await client.query(
        "SELECT schema_name FROM information_schema.schemata WHERE schema_name = $1",
        [DEFAULT_SCHEMA],
      );
      assert.deepEqual(
        rows.map((row) => row.schema_name),
        [DEFAULT_SCHEMA],
        "BullMQ's migrator must have created the default 'bullmq' schema",
      );
    });
  },
);

liveTest(
  "PostgreSQL",
  "PostgreSQL backend: a redeploy performs no schema change",
  { skip: skipReason },
  async ({ store: shared, nr }) => {
    const store = await freshStore(shared, "redeploy");
    const $ = scope("redeploy");
    // A distinct cmd node id per deployment: a status the first deployment publishes late can
    // never satisfy the second deployment's wait.
    const deployFlow = (n) => {
      const $n = scope(`redeploy${n}`);
      return nr.deploy(
        flow(
          queueNode(store, $("queue"), "redeploycasts"),
          through($n, "cmd", { type: "bullmq cmd", queue: $("queue") }),
        ),
      );
    };
    // The status of the bullmq cmd node mirrors the config node's backend status, which
    // settles only after a real round trip to PostgreSQL (schema check or migration).
    async function deployAndReadLedger(n) {
      await deployFlow(n);
      await nr.waitFor("status", status(`redeploy${n}-cmd`, "connected"));
      return withClient(store, async (client) => {
        const { rows } = await client.query(
          `SELECT version, name, applied_at FROM "${DEFAULT_SCHEMA}".migration ORDER BY version`,
        );
        return rows.map((row) => ({
          version: row.version,
          name: row.name,
          appliedAt: row.applied_at.toISOString(),
        }));
      });
    }

    const firstDeploy = await deployAndReadLedger(1);
    assert.ok(
      firstDeploy.length > 0,
      "the first deploy must have recorded at least one applied migration",
    );

    // A full deploy closes every node (the config node closes its queue's PostgresConnection)
    // and starts the identical flow again. Its own "connected" status proves the second
    // backend really connected before the ledger is read.
    const secondDeploy = await deployAndReadLedger(2);

    assert.deepEqual(
      secondDeploy,
      firstDeploy,
      "a redeploy must not touch the schema version ledger -- same rows, same applied_at",
    );
  },
);

liveTest(
  "PostgreSQL",
  "PostgreSQL backend: migrations off against a never-migrated database reports the actionable schema error and stays usable",
  { skip: skipReason },
  async ({ store: shared, nr }) => {
    const store = await freshStore(shared, "migrateoff");
    const $ = scope("migoff");
    const start = nr.mark();
    await nr.deploy(
      flow(
        queueNode(store, $("queue"), "migrateoffcasts", { migrate: false }),
        through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
        {
          id: $("run"),
          type: "bullmq run",
          queue: $("queue"),
          completionMode: "immediate",
          concurrency: 1,
          wires: [[]],
        },
        {
          id: $("events"),
          type: "bullmq events",
          queue: $("queue"),
          wires: [[]],
        },
        { id: $("flow"), type: "bullmq flow", queue: $("queue"), wires: [[]] },
        fence($("fence")),
      ),
    );

    // The config node's status (mirrored by cmd) must not settle as connected, and each of
    // the three other independently created backends (worker, events, flow producer) must
    // observe the unmigrated schema on its own. A "disconnected" status alone cannot tell a
    // rejected readiness from a synchronous construction failure; that distinction is owned by
    // the "synchronous postgres construction failure" tests in
    // test/node-red-registration.test.js.
    const marker = "[bullmq-queue-server:migrateoffcasts] ";
    await nr.waitFor("error", (line) => line.includes(marker));
    for (const name of ["cmd", "run", "events", "flow"]) {
      await nr.waitFor("status", status($(name), "disconnected"));
    }
    // Status records come over /comms and log lines over stdout, so a status can overtake an
    // earlier log line. The fence closes the window on the log stream, before the failing
    // command below (which logs an error of its own).
    const settled = await logFence(nr, $("fence"));
    for (const name of ["cmd", "run", "events", "flow"]) {
      assert.deepEqual(
        lastStatus(nr, $(name), start, settled),
        DISCONNECTED,
        name,
      );
    }
    assert.deepEqual(
      nr
        .history(start, settled)
        .filter(
          (rec) =>
            rec.kind === "status" &&
            ["cmd", "run", "events", "flow"].some((n) => rec.id === $(n)) &&
            rec.data.text === "connected",
        )
        .map((rec) => rec.id),
      [],
      "no node may report connected against an unmigrated schema",
    );

    // Every error-level line of the startup window, whatever node it names.
    const errors = nr
      .history(start, settled)
      .filter((rec) => rec.kind === "log" && /\[error\]/.test(rec.data))
      .map((rec) => rec.data);
    assert.equal(
      errors.length,
      1,
      `exactly one actionable report, not a stack trace: ${errors.join("\n")}`,
    );
    assert.ok(
      errors[0].includes(marker),
      "the report comes from the config node",
    );
    // Without the Node-RED console prefix: BullMQ's own real message (built from the exported
    // error class rather than reproduced by hand) plus this package's actionable suffix. The
    // suffix is matched on its distinctive part so rewording the sentence does not require
    // editing a duplicate here.
    const body = errors[0].slice(errors[0].indexOf(marker) + marker.length);
    assert.ok(
      body.startsWith(new SchemaMigrationRequiredError(DEFAULT_SCHEMA).message),
      `report must start with BullMQ's own message, got: ${body}`,
    );
    assert.ok(body.includes('"migrate" property'));
    assert.ok(
      !nr.history(start, settled).some((rec) => /^\s+at /.test(rec.data)),
      "not a stack trace",
    );

    await withClient(store, async (client) => {
      const { rows } = await client.query(
        "SELECT table_name FROM information_schema.tables WHERE table_schema = $1 AND table_name = 'migration'",
        [DEFAULT_SCHEMA],
      );
      assert.equal(
        rows.length,
        0,
        "the database must genuinely never have been migrated",
      );
    });

    // Stays usable: a later command must settle -- as an error surfaced through this node's
    // own node.error(err, msg), same as any other rejected msg.cmd -- rather than hang.
    // Bounded, so this proves "settled within the window", not "can never hang".
    await assert.rejects(
      request(nr, $, "cmd", { cmd: "add", payload: "should not hang" }),
      /cmd failed: .+/,
      "the add command must fail with an error, not hang silently",
    );
  },
);

liveTest(
  "PostgreSQL",
  "PostgreSQL backend: a bullmq flow deployed alone against an unmigrated schema reports through the config node, once, and not on itself",
  { skip: skipReason },
  async ({ store: shared, nr }) => {
    const store = await freshStore(shared, "flowonly");
    const $ = scope("flowonly");
    const start = nr.mark();
    await nr.deploy(
      flow(
        queueNode(store, $("queue"), "flowonlycasts", { migrate: false }),
        {
          id: $("flow"),
          type: "bullmq flow",
          name: "flowonly",
          queue: $("queue"),
          wires: [[]],
        },
        fence($("fence")),
      ),
    );
    await nr.waitFor("status", status($("flow"), "disconnected"), {
      after: start,
    });
    const settled = await logFence(nr, $("fence"));
    const errors = nr
      .history(start, settled)
      .filter((rec) => rec.kind === "log" && /\[error\]/.test(rec.data))
      .map((rec) => rec.data);
    assert.equal(errors.length, 1, errors.join("\n"));
    assert.ok(
      errors[0].includes("[bullmq-queue-server:flowonlycasts]"),
      "the startup failure goes through the config node's latch",
    );
    assert.ok(!errors[0].includes("[bullmq flow:"), "not on the flow node");
    assert.deepEqual(lastStatus(nr, $("flow"), start, settled), DISCONNECTED);
  },
);

liveTest(
  "PostgreSQL",
  "PostgreSQL backend: terminated sessions are reported once on each runtime node and never on the config node",
  { skip: skipReason },
  async ({ store: shared, nr }) => {
    const store = await freshStore(shared, "lostsessions");
    const $ = scope("lostsessions");
    const owners = {
      flow: "[bullmq flow:lostflow]",
      run: "[bullmq run:lostrun]",
      events: "[bullmq events:lostevents]",
    };
    await nr.deploy(
      flow(
        queueNode(store, $("queue"), "lostsessionscasts", { max: "1" }),
        {
          id: $("flow"),
          type: "bullmq flow",
          name: "lostflow",
          queue: $("queue"),
          wires: [[]],
        },
        {
          id: $("run"),
          type: "bullmq run",
          name: "lostrun",
          queue: $("queue"),
          completionMode: "immediate",
          concurrency: 1,
          wires: [[]],
        },
        {
          id: $("events"),
          type: "bullmq events",
          name: "lostevents",
          queue: $("queue"),
          wires: [[]],
        },
        fence($("fence")),
      ),
    );
    await Promise.all(
      Object.keys(owners).map((name) =>
        nr.waitFor("status", status($(name), "connected")),
      ),
    );

    // Only the pooled sessions (application_name ''), once they are idle again after the
    // worker's probes: after LISTEN bullmq_jobs the worker runs has_waiting_job, then next_delay,
    // on its pooled client (pool max 1 serializes them), and a client that is checked out when it
    // is terminated bypasses pg-pool's idle listener. So wait for the two LISTEN clients and an
    // idle pooled session whose last query is next_delay, with no pooled session busy. Pool max
    // is 1, so each of the three resources has one pooled session, and pg-pool reports an idle
    // session's loss once. The server is the only place that shows this, so it is polled.
    let down;
    await withClient(store, async (client) => {
      const deadline = AbortSignal.timeout(10000);
      for (;;) {
        const { rows } = await client.query(
          `SELECT count(*) FILTER (WHERE query LIKE '%LISTEN bullmq_%') AS listeners,
                  count(*) FILTER (WHERE application_name = '') AS pooled,
                  count(*) FILTER (WHERE application_name = '' AND state <> 'idle') AS busy,
                  count(*) FILTER (WHERE application_name = '' AND state = 'idle' AND query LIKE '%next_delay%') AS probed
             FROM pg_stat_activity
            WHERE datname = $1 AND backend_type = 'client backend' AND pid <> pg_backend_pid()`,
          [store.database],
        );
        const { listeners, pooled, busy, probed } = rows[0];
        if (
          Number(listeners) >= 2 &&
          Number(pooled) >= 3 &&
          Number(busy) === 0 &&
          Number(probed) >= 1
        ) {
          break;
        }
        // allow-timer: no server event says "the sessions are idle", so poll their state every
        // 50 ms until the deadline
        await sleep(50, undefined, { signal: deadline });
      }
      down = nr.mark();
      await client.query(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND application_name = '' AND backend_type = 'client backend' AND pid <> pg_backend_pid()",
        [store.database],
      );
    });
    await Promise.all(
      Object.entries(owners).flatMap(([name, owner]) => [
        nr.waitFor("status", status($(name), "disconnected"), { after: down }),
        nr.waitFor("error", (line) => line.includes(owner), { after: down }),
      ]),
    );
    const fenced = await logFence(nr, $("fence"));
    const errors = nr
      .history(down, fenced)
      .filter((rec) => rec.kind === "log" && /\[error\]/.test(rec.data))
      .map((rec) => rec.data);
    assert.deepEqual(
      errors.filter((line) => line.includes("[bullmq-queue-server")),
      [],
      "the config node must not log a runtime resource's error",
    );
    for (const name of Object.keys(owners)) {
      assert.deepEqual(
        lastStatus(nr, $(name), down, fenced),
        DISCONNECTED,
        name,
      );
    }
    // One pooled session each, terminated while idle: one pool error, so one line per node. A
    // second listener on any of them would log twice.
    for (const [name, owner] of Object.entries(owners)) {
      assert.equal(
        errors.filter((line) => line.includes(owner)).length,
        1,
        `${name}: ${errors.join("\n")}`,
      );
    }
  },
);

liveTest(
  "PostgreSQL",
  "PostgreSQL backend: a custom schema is used end to end, and a blank schema still defaults to bullmq",
  { skip: skipReason },
  async ({ store: shared, nr }) => {
    // migrator.js runs `CREATE SCHEMA IF NOT EXISTS` for whatever schema it is told, so a
    // custom schema is a config value against one plain database -- no dedicated fixture
    // needed. Both halves share the one database.
    const store = await freshStore(shared, "schemas");

    // Half 1: a custom schema, used end to end -- the job itself must land in that schema's
    // `job` table, not just the schema existing.
    const customSchema = "custom_ns";
    const $ = scope("custom");
    await nr.deploy(
      flow(
        queueNode(store, $("queue"), "customschemacasts", {
          schema: customSchema,
        }),
        manualAckNodes($, $("queue")),
      ),
    );
    const [completed, added] = await Promise.all([
      nr.waitFor("debug", (d) => d.id === $("job-out"), { ms: 10000 }),
      // No removeOnComplete: the row must still be there to query after completion.
      request(nr, $, "cmd", {
        cmd: "add",
        payload: "custom schema payload",
      }),
    ]);
    const jobId = added.payload.id;
    assert.equal(completed.data.msg.payload, "custom schema payload");

    // Closing every node drains the worker, so the job row has reached "completed".
    await nr.deploy(flow());

    await withClient(store, async (client) => {
      const { rows: customRows } = await client.query(
        `SELECT queue, state, data FROM "${customSchema}".job WHERE id = $1`,
        [jobId],
      );
      assert.equal(
        customRows.length,
        1,
        "the completed job must be a real row in the custom schema's job table",
      );
      assert.equal(customRows[0].queue, "customschemacasts");
      assert.equal(customRows[0].state, "completed");
      assert.equal(customRows[0].data.payload, "custom schema payload");

      // Half 2: no schema field at all -- must default to "bullmq", and the job must land
      // there too, not merely a schema of that name existing.
      const $b = scope("blank");
      await nr.deploy(
        flow(
          queueNode(store, $b("queue"), "blankschemacasts"),
          through($b, "cmd", { type: "bullmq cmd", queue: $b("queue") }),
        ),
      );
      const blank = await request(nr, $b, "cmd", {
        cmd: "add",
        payload: "blank schema payload",
        jobopts: { removeOnComplete: true },
      });
      const { rows: defaultRows } = await client.query(
        `SELECT queue, data FROM "${DEFAULT_SCHEMA}".job WHERE id = $1`,
        [blank.payload.id],
      );
      assert.equal(
        defaultRows.length,
        1,
        "a blank schema field must land the job in BullMQ's default schema",
      );
      assert.equal(defaultRows[0].queue, "blankschemacasts");
      assert.equal(defaultRows[0].data.payload, "blank schema payload");
    });
  },
);

// IN PROCESS, deliberately, against the real PostgreSQL container (no Node-RED child, and no
// Node-RED test-helper package): the test calls releaseResource on the worker directly, which is
// bull-queue.js's own production close path (releaseResource -> closeResourcePair ->
// closeResource -> closeBudgetFor). Closing `bullmq run` through Node-RED would run
// acknowledgements.rejectByRunNode first (the run node's "close" handler), which fails the
// active manual job on purpose before the drain and so defeats the point. The child harness
// cannot skip that step. The node constructors are driven with a minimal RED, the same
// helper-free pattern as test/shutdown.test.js.
function createRED(server) {
  const registered = new Map();
  let nextId = 0;
  return {
    registered,
    nodes: {
      createNode(node) {
        Object.setPrototypeOf(node, EventEmitter.prototype);
        EventEmitter.call(node);
        node.id = `midjob-node-${++nextId}`;
        node.status = (s) => node.emit("status-set", s);
        node.error = (err) => node.emit("error-reported", err);
        node.send = (msg) => node.emit("sent", msg);
      },
      getNode: () => server.current,
      registerType(type, constructor) {
        registered.set(type, constructor);
      },
    },
  };
}

// The config node's backend status starts "connecting" and settles to "connected" or
// "disconnected" only after a real round trip to PostgreSQL (schema check or migration).
// readBackendStatus calls back at once with the current value, so read it first and listen
// only when it has not settled yet.
async function untilBackendSettled(server, ms = 15000) {
  const changes = new EventEmitter();
  let current;
  const stop = server.readBackendStatus((value) => {
    current = value;
    changes.emit("status", value);
  });
  try {
    if (current !== "connecting") {
      return current;
    }
    for await (const [value] of on(changes, "status", {
      signal: AbortSignal.timeout(ms),
    })) {
      if (value !== "connecting") {
        return value;
      }
    }
  } finally {
    stop();
  }
}

async function invokeClose(node) {
  const handler = node.listeners("close")[0];
  assert.ok(handler, "node must register a close handler");
  const done = once(node, "closed-done", {
    signal: AbortSignal.timeout(30000),
  });
  handler.call(node, false, (err) => node.emit("closed-done", err));
  const [err] = await done;
  if (err) {
    throw err;
  }
}

test(
  "PostgreSQL backend: close lets a worker mid-job finish against a healthy database",
  // Starting its own container is part of this test, so the timeout is the shared setup budget
  // plus the 60 s body deadline and a 5 s margin, as in test/helpers/live.js.
  { skip: skipReason, timeout: SETUP_MS + 60000 + 5000 },
  async () => {
    const starting = startPostgres();
    let container;
    try {
      container = await within(starting, SETUP_MS, setupMessage);
    } catch (err) {
      // A container that finishes starting after the deadline must still be removed.
      try {
        await (await starting).stop();
      } catch {
        // the setup error is the one to report
      }
      throw err;
    }
    let server;
    let runNode;
    try {
      const holder = {};
      const RED = createRED(holder);
      registerBullMQNodes(RED);
      const construct = (type, config, extra = {}) => {
        const node = extra;
        RED.registered.get(type).call(node, config);
        return node;
      };
      // The config node's password is a credential, set where Node-RED would put it.
      server = construct(
        "bullmq-queue-server",
        POSTGRES_ADAPTER.queueConfig("queue", "midjobcasts", container),
        { credentials: POSTGRES_ADAPTER.credentials(container).queue },
      );
      holder.current = server;
      runNode = construct("bullmq run", {
        queue: "queue",
        completionMode: "manual",
        ackTimeout: 300000,
        concurrency: 1,
      });
      const cmd = construct("bullmq cmd", { queue: "queue" });
      const jobNode = construct("bullmq job", { action: "complete" });

      assert.equal(
        await untilBackendSettled(server),
        "connected",
        "the database is healthy and reachable, so the backend must settle connected",
      );

      // Both waits are listed before the input, which is emitted last, so both are armed
      // when it runs and a timeout of either one is observed.
      const [[addMsg], [inFlightMsg]] = await Promise.all([
        once(cmd, "sent", { signal: AbortSignal.timeout(10000) }),
        once(runNode, "sent", { signal: AbortSignal.timeout(10000) }),
        (async () => {
          cmd.emit(
            "input",
            { cmd: "add", payload: "mid-job payload" },
            (msg) => cmd.emit("sent", msg),
            () => {},
          );
        })(),
      ]);
      const jobId = addMsg.payload.id;
      assert.equal(inFlightMsg.bull.jobId, jobId);
      const ackId = inFlightMsg.bull.ackId;

      // The worker's processor is now genuinely blocked awaiting this acknowledgement -- the
      // same shape as the measured "processor sleeps ~3s" scenario, comfortably past
      // CLOSE_GRACE_MS (1000ms) and well inside the PostgreSQL close budget.
      const PROCESSOR_DELAY_MS = 3000;
      let ackAccepted = false;
      async function completeAfterDelay() {
        await sleep(PROCESSOR_DELAY_MS); // allow-timer: simulated job work (the processor blocked on its acknowledgement), not a wait
        const finished = once(jobNode, "finished");
        jobNode.emit(
          "input",
          { cmd: "complete", payload: "mid-job payload", bull: { ackId } },
          () => {},
          (err) => jobNode.emit("finished", err),
        );
        const [err] = await finished;
        assert.equal(err, undefined, "the acknowledgement must be accepted");
        ackAccepted = true;
      }
      // BullMQ emits "completed" after moveToCompleted resolves, so this listener proves the
      // job reached its final state before close returned.
      let completedFired = false;
      runNode.worker.on("completed", (job) => {
        completedFired ||= job.id === jobId;
      });

      async function release() {
        const releaseStarted = Date.now();
        await server.releaseResource(runNode.worker);
        // Measured the moment release returns, not after the acknowledgement settles.
        const elapsedMs = Date.now() - releaseStarted;
        assert.ok(
          ackAccepted,
          "close must have waited for the acknowledgement, not returned before it",
        );
        assert.ok(
          completedFired,
          "the worker must have completed the job before close returned",
        );
        return elapsedMs;
      }
      const [, releaseElapsedMs] = await Promise.all([
        completeAfterDelay(),
        release(),
      ]);
      const finalJob = await server.getQueue().getJob(jobId);
      assert.equal(
        await finalJob.getState(),
        "completed",
        "the job must complete normally, not be abandoned to the stalled checker",
      );

      assert.ok(
        releaseElapsedMs > 1500,
        `close must wait past the fast CLOSE_GRACE_MS cap for the in-flight job, not cut it off (took ${releaseElapsedMs}ms)`,
      );
      assert.ok(
        releaseElapsedMs < 9000,
        `close must settle once the job finishes, not run all the way to the GRACEFUL_CLOSE_MS ceiling (took ${releaseElapsedMs}ms)`,
      );
    } finally {
      try {
        if (runNode?.listeners) {
          await invokeClose(runNode);
        }
        if (server) {
          await invokeClose(server);
        }
      } finally {
        await container.stop();
      }
    }
  },
);

liveTest(
  "PostgreSQL",
  "PostgreSQL backend: the queue, worker, events and flow owners all use the one configured schema",
  { skip: skipReason },
  async ({ store: shared, nr }) => {
    // All four owners are built from the one config node's pool settings. If the first of them
    // took the schema out of that shared object, the others would migrate and use BullMQ's
    // default schema instead: wrong data, not a crash. So each owner does its own work here,
    // and the database must hold the configured schema alone.
    const store = await freshStore(shared, "sharedschema");
    const $ = scope("sharedschema");
    const schema = "shared_ns";
    await nr.deploy(flow());
    await nr.deploy(
      flow(
        queueNode(store, $("queue"), "sharedschemacasts", { schema }),
        through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
        {
          id: $("run"),
          type: "bullmq run",
          queue: $("queue"),
          completionMode: "immediate",
          concurrency: 1,
          wires: [[$("run-out")]],
        },
        debug($("run-out")),
        {
          id: $("events"),
          type: "bullmq events",
          queue: $("queue"),
          // "delayed" exists only for the subscription probe.
          events: "delayed,completed",
          wires: [[$("events-out")]],
        },
        debug($("events-out")),
        through($, "flow", { type: "bullmq flow", queue: $("queue") }),
      ),
    );
    for (const name of ["cmd", "run", "flow"]) {
      await nr.waitFor(
        "status",
        (s, rec) =>
          rec.id === $(name) &&
          s.fill === "green" &&
          s.shape === "dot" &&
          s.text === "connected",
      );
    }
    await proveEventsLive($, nr, { delay: 600000 }, "delayed", {
      observer: await POSTGRES_ADAPTER.eventsObserver(store),
      queue: "sharedschemacasts",
    });

    // The events owner reports the completion only after the worker owner ran the
    // job that the queue owner added.
    const start = nr.mark();
    const [completed, added] = await Promise.all([
      nr.waitFor(
        "debug",
        (d) => d.id === $("events-out") && d.msg.topic === "completed",
        {
          after: start,
          ms: 10000,
        },
      ),
      request(nr, $, "cmd", { cmd: "add", payload: "shared schema payload" }),
    ]);
    assert.equal(completed.data.msg.payload.jobId, added.payload.id);
    // The worker owner runs the flow's parent job too, and the events owner reports it.
    const [parentDone, parent] = await Promise.all([
      nr.waitFor(
        "debug",
        (d) =>
          d.id === $("events-out") &&
          d.msg.topic === "completed" &&
          d.msg.payload.jobId !== added.payload.id,
        { after: nr.mark(), ms: 10000 },
      ),
      request(nr, $, "flow", {
        payload: {
          name: "parent",
          queueName: "sharedschemacasts",
          data: { payload: "flow payload" },
        },
      }),
    ]);
    assert.equal(parentDone.data.msg.payload.jobId, parent.payload.job.id);

    await withClient(store, async (client) => {
      const { rows: schemas } = await client.query(
        "SELECT schema_name FROM information_schema.schemata WHERE schema_name = ANY($1) ORDER BY 1",
        [[schema, DEFAULT_SCHEMA]],
      );
      assert.deepEqual(
        schemas.map((row) => row.schema_name),
        [schema],
        "no owner may have migrated BullMQ's default schema",
      );
      const { rows } = await client.query(
        `SELECT id, name, state FROM "${schema}".job WHERE id = ANY($1) ORDER BY name`,
        [[added.payload.id, parent.payload.job.id]],
      );
      assert.deepEqual(
        rows.map(({ name, state }) => ({ name, state })),
        [
          { name: "default", state: "completed" },
          { name: "parent", state: "completed" },
        ],
      );
    });
  },
);

liveTest(
  "PostgreSQL",
  "PostgreSQL backend: four independently created backends migrate a fresh database exactly once",
  { skip: skipReason },
  async ({ store: shared, nr }) => {
    // createPostgresBackend builds a fresh PostgresConnection per call, so the queue, worker,
    // events and flow resources each run `migrate` on their own first waitUntilReady()
    // against a database that has never been migrated. BullMQ serialises them with a
    // transaction-scoped advisory lock; the requirement is idempotence across those
    // independent backends, not a single call. If the lock did not hold, this is where
    // duplicate ledger rows or a migration error would show up.
    const store = await freshStore(shared, "migraterace");
    const $ = scope("race");
    // An empty flow first closes the previous test's nodes, so none of their teardown can
    // fall inside the startup window checked below.
    await nr.deploy(flow());
    const start = nr.mark();
    await nr.deploy(
      flow(
        queueNode(store, $("queue"), "migraterace"),
        { id: $("cmd"), type: "bullmq cmd", queue: $("queue"), wires: [[]] },
        {
          id: $("run"),
          type: "bullmq run",
          queue: $("queue"),
          completionMode: "immediate",
          concurrency: 1,
          wires: [[]],
        },
        {
          id: $("events"),
          type: "bullmq events",
          queue: $("queue"),
          wires: [[]],
        },
        { id: $("flow"), type: "bullmq flow", queue: $("queue"), wires: [[]] },
        fence($("fence")),
      ),
    );

    // Each node reports connected only after its own backend became ready.
    for (const name of ["cmd", "run", "events", "flow"]) {
      await nr.waitFor("status", status($(name), "connected"));
    }
    // The fence closes the window on the log stream (see logFence).
    const settled = await logFence(nr, $("fence"));
    // Every error-level record of the startup window, whatever node it names.
    assert.deepEqual(
      nr
        .history(start, settled)
        .filter((rec) => rec.kind === "log" && /\[error\]/.test(rec.data))
        .map((rec) => rec.data),
      [],
    );

    await withClient(store, async (client) => {
      const { rows } = await client.query(
        `SELECT version FROM "${DEFAULT_SCHEMA}".migration ORDER BY version`,
      );
      const versions = rows.map((row) => Number(row.version));
      assert.deepEqual(
        versions,
        [...new Set(versions)],
        "a migration must be recorded once, not once per backend that raced for it",
      );
      assert.equal(
        versions.at(-1),
        LATEST_SCHEMA_VERSION,
        "the ledger must reach the schema version this BullMQ ships",
      );
    });
  },
);
