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
const { execFile } = require("node:child_process");
const fs = require("node:fs");
const net = require("node:net");
const os = require("node:os");
const path = require("node:path");
const { promisify } = require("node:util");
const execFileAsync = promisify(execFile);
const { EventEmitter, on, once } = require("node:events");
const { setTimeout: sleep } = require("node:timers/promises");
const test = require("node:test");

const {
  DEFAULT_SCHEMA,
  LATEST_SCHEMA_VERSION,
  SchemaMigrationRequiredError,
} = require("bullmq");
// Not public API: the list of migrations BullMQ ships. test/schema-notice.test.js fails first
// if a BullMQ upgrade moves it.
const { MIGRATIONS } = require("bullmq/dist/cjs/postgres/migrations");
const { oldSchemaNotice } = require("../lib/schema-notice");
const registerBullMQNodes = require("../bull-queue");
const { debug, fence, flow } = require("./helpers/flows");
const { childEnv } = require("./helpers/node-red");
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
  buildSchemaAt,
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

async function buildSchemaAtVersion(store, upTo) {
  await withClient(store, (client) =>
    buildSchemaAt(client, DEFAULT_SCHEMA, upTo),
  );
}

// A warning from any node (the config node's queue, a worker, events, flow).
const OLD_SCHEMA_WARNING = /\[warn\] \[[^\]]+\] PostgreSQL schema/;
const CHECK_DONE = /\[debug\] \[[^\]]+\] PostgreSQL schema check done for/;

// Resolves once `count` schema checks (one per PostgreSQL resource created by the deploy at
// `start`) have finished, so a "no warning" assertion cannot run before the check does.
async function schemaChecksDone(nr, start, count) {
  const done = (l) => CHECK_DONE.test(l);
  await nr.waitFor("log", done, {
    after: start,
    sequence: Array(count - 1).fill(done),
  });
}

async function ledgerVersions(store) {
  return withClient(store, async (client) => {
    const { rows } = await client.query(
      `SELECT version FROM "${DEFAULT_SCHEMA}".migration ORDER BY version`,
    );
    return rows.map((row) => row.version);
  });
}

liveTest(
  "PostgreSQL",
  "PostgreSQL backend: migrations off against a schema at 0004 warns, at each deploy, and the node still works",
  { skip: skipReason },
  async ({ store: shared, nr }) => {
    const store = await freshStore(shared, "oldschema");
    await buildSchemaAtVersion(store, 4);
    const before = await ledgerVersions(store);
    assert.deepEqual(before, [1, 2, 3, 4]);

    for (const n of [1, 2]) {
      const $ = scope(`oldschema${n}`);
      const start = nr.mark();
      await nr.deploy(
        flow(
          queueNode(store, $("queue"), "oldschemacasts", { migrate: false }),
          through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
          fence($("fence")),
        ),
      );
      const warned = await nr.waitFor(
        "log",
        (l) => OLD_SCHEMA_WARNING.test(l),
        { after: start },
      );
      const text = warned.data;
      assert.ok(text.includes(`"${DEFAULT_SCHEMA}"`), text);
      assert.ok(text.includes("0004_relay"), text);
      assert.ok(text.includes(MIGRATIONS.at(-1).name), text);
      assert.ok(text.includes("0005_flow_parent_release"), text);
      assert.ok(text.includes("0006_dedup_reschedule"), text);
      assert.match(text, /turn Migrations on once/i);
      // Every missing migration is named in the list after the header, and the three with a
      // known effect say what it is there.
      const listAt = text.indexOf("missing fixes and features:");
      assert.ok(listAt > 0, text);
      const listEnd = text.indexOf(". To migrate,", listAt);
      assert.ok(listEnd > listAt, text);
      const list = text.slice(listAt, listEnd + 2);
      for (const missing of MIGRATIONS.filter((m) => m.version > 4)) {
        assert.ok(list.includes(missing.name), `${missing.name}: ${text}`);
      }
      assert.ok(
        list.includes(
          "0005_flow_parent_release (a bullmq flow parent can be released before all its children finish)",
        ),
        text,
      );
      assert.ok(
        list.includes(
          "0006_dedup_reschedule (deduplication.reschedule does nothing)",
        ),
        text,
      );
      assert.ok(
        list.includes(
          "0013_get_range_ascending (getJobs can select incorrect jobs when you request a range of waiting or active jobs in ascending order)",
        ),
        text,
      );
      // The other missing migrations are named only, with no effect in parentheses.
      for (const missing of MIGRATIONS.filter(
        (m) => m.version > 6 && m.version !== 13,
      )) {
        assert.ok(
          list.includes(`${missing.name},`) ||
            list.includes(`${missing.name}. `),
          text,
        );
        assert.ok(!list.includes(`${missing.name} (`), text);
      }
      assert.match(text, /missing fixes and features/i);
      assert.ok(text.includes(`runMigrations(client, "${DEFAULT_SCHEMA}")`));
      assert.match(text, /user that can change the schema/);
      assert.ok(
        text.endsWith("https://docs.bullmq.io/guide/postgresql#migrations"),
        text,
      );
      assert.ok(!/password/i.test(text), "no secret in the warning");

      // Still works, and a warning is not an error: no Catch node fires, no error log line.
      const added = await request(nr, $, "cmd", {
        cmd: "add",
        payload: "on an old schema",
      });
      assert.equal(added.payload.name, "default");
      const settled = await logFence(nr, $("fence"));
      const records = nr.history(start, settled);
      assert.equal(
        records.filter(
          (r) => r.kind === "log" && OLD_SCHEMA_WARNING.test(r.data),
        ).length,
        1,
        "exactly one warning per connection of the shared queue",
      );
      assert.deepEqual(
        records.filter((r) => r.kind === "log" && /\[error\]/.test(r.data)),
        [],
      );
    }
    assert.deepEqual(await ledgerVersions(store), before, "read only");
  },
);

liveTest(
  "PostgreSQL",
  "PostgreSQL backend: the old-schema warning of a custom schema names that schema in the repair command",
  { skip: skipReason },
  async ({ store: shared, nr }) => {
    const store = await freshStore(shared, "customold");
    await withClient(store, (client) => buildSchemaAt(client, "orders", 4));
    const $ = scope("customold");
    const start = nr.mark();
    await nr.deploy(
      flow(
        queueNode(store, $("queue"), "customoldcasts", {
          migrate: false,
          schema: "orders",
        }),
        through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
      ),
    );
    const warned = await nr.waitFor("log", (l) => OLD_SCHEMA_WARNING.test(l), {
      after: start,
    });
    assert.ok(warned.data.includes('PostgreSQL schema "orders"'), warned.data);
    assert.ok(
      warned.data.includes('runMigrations(client, "orders")'),
      warned.data,
    );
    assert.ok(!warned.data.includes('"bullmq"'), warned.data);
  },
);

liveTest(
  "PostgreSQL",
  "PostgreSQL backend: migrations off against an up-to-date schema gives no old-schema warning",
  { skip: skipReason },
  async ({ store: shared, nr }) => {
    const store = await freshStore(shared, "currentschema");
    await buildSchemaAtVersion(store, LATEST_SCHEMA_VERSION);
    const $ = scope("currentschema");
    const start = nr.mark();
    await nr.deploy(
      flow(
        queueNode(store, $("queue"), "currentschemacasts", { migrate: false }),
        through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
        {
          id: $("run"),
          type: "bullmq run",
          queue: $("queue"),
          completionMode: "immediate",
          concurrency: 1,
          wires: [[]],
        },
        fence($("fence")),
      ),
    );
    // The shared queue and the worker each check once; no warning may come after both are done.
    await schemaChecksDone(nr, start, 2);
    await request(nr, $, "cmd", { cmd: "add", payload: "current" });
    const settled = await logFence(nr, $("fence"));
    assert.deepEqual(
      nr
        .history(start, settled)
        .filter((r) => r.kind === "log" && OLD_SCHEMA_WARNING.test(r.data)),
      [],
    );
  },
);

// The two ways the warning tells a user to migrate, followed as written. Each starts from the
// schema at 0004 that triggers the warning, and ends with a complete ledger, a feature of a
// migration that was missing (0006, deduplication.reschedule) working, and no warning with
// Migrations off again.
const ALL_VERSIONS = MIGRATIONS.map((m) => m.version);

async function deployOldCmd(nr, store, $, migrate) {
  const start = nr.mark();
  await nr.deploy(
    flow(
      queueNode(store, $("queue"), "migpath", { migrate }),
      through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
      fence($("fence")),
    ),
  );
  await nr.waitFor("status", status($("cmd"), "connected"));
  return start;
}

async function assertNoWarning(nr, $, start) {
  await schemaChecksDone(nr, start, 1);
  const settled = await logFence(nr, $("fence"));
  assert.deepEqual(
    nr
      .history(start, settled)
      .filter((r) => r.kind === "log" && OLD_SCHEMA_WARNING.test(r.data)),
    [],
  );
}

async function assertRescheduleWorks(nr, $) {
  const dedup = { id: "k", reschedule: true };
  await request(nr, $, "cmd", {
    cmd: "add",
    payload: "first",
    jobopts: { jobId: "first", delay: 600000, deduplication: dedup },
  });
  await request(nr, $, "cmd", {
    cmd: "add",
    payload: "second",
    jobopts: { jobId: "second", delay: 1200000, deduplication: dedup },
  });
  const job = await request(nr, $, "cmd", { cmd: "getJob", jobId: "first" });
  assert.equal(job.payload.delay, 1200000, "reschedule moved the delayed job");
}

liveTest(
  "PostgreSQL",
  "PostgreSQL backend: turning Migrations on once brings an old schema up to date and the warning stops",
  { skip: skipReason },
  async ({ store: shared, nr }) => {
    const store = await freshStore(shared, "pathmigrateon");
    await buildSchemaAtVersion(store, 4);
    const $ = scope("patha");
    const warnedAt = nr.mark();
    await deployOldCmd(nr, store, scope("patha-warn"), false);
    await nr.waitFor("log", (l) => OLD_SCHEMA_WARNING.test(l), {
      after: warnedAt,
    });

    await deployOldCmd(nr, store, $, true);
    assert.deepEqual(await ledgerVersions(store), ALL_VERSIONS);
    await assertRescheduleWorks(nr, $);

    const start = await deployOldCmd(nr, store, scope("patha-off"), false);
    await assertNoWarning(nr, scope("patha-off"), start);
  },
);

liveTest(
  "PostgreSQL",
  'PostgreSQL backend: running runMigrations(client, "bullmq") outside Node-RED brings an old schema up to date and the warning stops',
  { skip: skipReason },
  async ({ store: shared, nr }) => {
    const store = await freshStore(shared, "pathrunmigrations");
    await buildSchemaAtVersion(store, 4);
    // The documented step, run as written: the script block of docs/CONNECTIONS.md, with the
    // placeholders filled in and the TLS block left out (this server has no TLS), saved in a
    // user directory where this package is installed (a link to it) and run with node.
    const docs = fs.readFileSync(
      path.join(__dirname, "..", "docs", "CONNECTIONS.md"),
      "utf8",
    );
    const block = docs
      .match(
        /[Rr]un it there with `node`:\n\n {3}```js\n([\s\S]*?)\n {3}```/,
      )[1]
      .replace(/^ {3}/gm, "");
    const script = block
      .replace(/^ *\/\/ Keep this block[\s\S]*?^ *\},\n/m, "")
      .replace("<Host>", "127.0.0.1")
      .replace("5432, // <Port>", `${store.port},`)
      .replace("<Database Name>", store.database)
      .replace("<migrator user>", store.user)
      .replace("<Schema>", DEFAULT_SCHEMA);
    assert.ok(!/<[A-Za-z ]+>/.test(script.replace(/\/\/.*$/gm, "")), script);
    const userDir = fs.mkdtempSync(path.join(os.tmpdir(), "nr-userdir-"));
    try {
      fs.mkdirSync(path.join(userDir, "node_modules", "@pauldeng"), {
        recursive: true,
      });
      fs.symlinkSync(
        path.join(__dirname, ".."),
        path.join(
          userDir,
          "node_modules",
          "@pauldeng",
          "node-red-contrib-bullmq",
        ),
      );
      fs.writeFileSync(path.join(userDir, "migrate.js"), script);
      await execFileAsync(process.execPath, ["migrate.js"], {
        cwd: userDir,
        env: { ...childEnv(), PGPASSWORD: store.password },
      });
    } finally {
      fs.rmSync(userDir, { recursive: true, force: true });
    }
    assert.deepEqual(await ledgerVersions(store), ALL_VERSIONS);

    const $ = scope("pathb");
    const start = await deployOldCmd(nr, store, $, false);
    await assertRescheduleWorks(nr, $);
    await assertNoWarning(nr, $, start);
  },
);

liveTest(
  "PostgreSQL",
  "PostgreSQL backend: a locked migration ledger does not hang the old-schema check or hold a session",
  { skip: skipReason },
  async ({ store: shared }) => {
    const store = await freshStore(shared, "lockedledger");
    await buildSchemaAtVersion(store, 4);
    const { Pool } = require("pg");
    const pool = new Pool({
      host: "127.0.0.1",
      port: store.port,
      user: store.user,
      password: store.password,
      database: store.database,
      max: 1,
    });
    // A maintenance session holds an exclusive lock on the ledger. With Pool Max 1, a read that
    // waited forever would also block every other query on the pool.
    await withClient(store, async (maintenance) => {
      await maintenance.query("BEGIN");
      await maintenance.query(
        `LOCK TABLE "${DEFAULT_SCHEMA}".migration IN ACCESS EXCLUSIVE MODE`,
      );
      try {
        // The server's lock_timeout ends the wait: no notice, no throw.
        assert.equal(await oldSchemaNotice(pool, DEFAULT_SCHEMA), undefined);
        // The session was released: the one-client pool serves the next query at once.
        const { rows } = await pool.query("SELECT 1 AS ok");
        assert.equal(rows[0].ok, 1);
      } finally {
        await maintenance.query("ROLLBACK");
      }
    });
    // Lock gone: the same check now sees the old schema.
    assert.match(
      await oldSchemaNotice(pool, DEFAULT_SCHEMA),
      /is at migration 0004_relay/,
    );
    await pool.end();
  },
);

// Node-RED deploys before PostgreSQL accepts connections: the producers' startup check fails.
// Once the database is reachable, the next bullmq cmd and bullmq flow messages must work
// without a redeploy. A TCP forwarder on a fixed port stands in for the database: closed first,
// then forwarding to the real one.
liveTest(
  "PostgreSQL",
  "PostgreSQL backend: bullmq cmd and bullmq flow recover when the database starts after the deploy",
  { skip: skipReason, timeout: 90000 },
  async ({ store: shared, nr }) => {
    const store = await freshStore(shared, "latestart");
    const $ = scope("latestart");
    const sockets = new Set();
    const forwarder = net.createServer((client) => {
      const server = net.connect(store.port, "127.0.0.1");
      for (const socket of [client, server]) {
        sockets.add(socket);
        socket.on("error", () => {});
        socket.on("close", () => sockets.delete(socket));
      }
      client.pipe(server).pipe(client);
    });
    // A free port, closed again: connections to it are refused until the forwarder listens.
    forwarder.listen(0, "127.0.0.1");
    await once(forwarder, "listening");
    const { port } = forwarder.address();
    forwarder.close();
    await once(forwarder, "close");
    try {
      await nr.deploy(
        flow(
          queueNode({ ...store, port }, $("queue"), "latestartcasts"),
          through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
          through($, "flow", { type: "bullmq flow", queue: $("queue") }),
          fence($("fence")),
        ),
      );
      const tree = { name: "parent", queueName: "latestartcasts", data: {} };
      // Two failed attempts each: the first is the deploy-time startup, the next a rebuilt one.
      for (let attempt = 0; attempt < 2; attempt++) {
        await assert.rejects(
          request(nr, $, "cmd", { cmd: "getJobCounts" }),
          /ECONNREFUSED/,
        );
        await assert.rejects(
          request(nr, $, "flow", { payload: tree }),
          /ECONNREFUSED/,
        );
      }

      forwarder.listen(port, "127.0.0.1");
      await once(forwarder, "listening");
      const recovering = nr.mark();
      // addBulk and add arrive together: both wait for one rebuilt producer.
      const [bulk, flowed, added] = await Promise.all([
        request(nr, $, "flow", { payload: [tree] }, 30000),
        request(nr, $, "flow", { payload: tree }, 30000),
        request(
          nr,
          $,
          "cmd",
          { cmd: "add", payload: "after the start" },
          30000,
        ),
      ]);
      assert.equal(bulk.payload.length, 1);
      assert.equal(flowed.payload.job.name, "parent");
      assert.equal(added.payload.name, "default");
      // The cmd node went from disconnected through connecting to connected, and the retired
      // queue's close did not paint it disconnected again.
      const settled = await logFence(nr, $("fence"));
      const texts = nr
        .history(recovering, settled)
        .filter((rec) => rec.kind === "status" && rec.id === $("cmd"))
        .map((rec) => rec.data.text);
      assert.ok(texts.includes("connecting"), JSON.stringify(texts));
      assert.deepEqual(lastStatus(nr, $("cmd"), recovering, settled), {
        fill: "green",
        shape: "dot",
        text: "connected",
      });
    } finally {
      await nr.deploy(flow());
      for (const socket of sockets) {
        socket.destroy();
      }
      if (forwarder.listening) {
        forwarder.close();
        await once(forwarder, "close");
      }
    }
  },
);
