// Deployment-matrix flow test on the real Node-RED harness (test/helpers/node-red.js): a child
// process, one per deployment, observed through the admin API and /comms. Run by
// scripts/run-deployment-tests.js against each Docker topology (and MemoryDB), which sets the
// BULLMQ_* variables the config node below is built from.
//
// Telemetry: the child preloads test/helpers/otel-recorder.js, which registers recording tracer
// and meter providers and reports every span and metric point as an "otel:" stdout line; this
// test waits on those log records. Credentials travel only in the POST /flows body.
const assert = require("node:assert/strict");
const path = require("node:path");
const test = require("node:test");

const { debug, flow } = require("./helpers/flows");
const {
  collect,
  otel,
  proveEventsLive,
  request,
  scope,
  through,
} = require("./helpers/live");
const { startNodeRed } = require("./helpers/node-red");
const {
  BOUNDED_RETRY,
  CLIENT_LIST_UNSUPPORTED,
  connectedPostgresObserver,
  readyRedisObserver,
} = require("./helpers/stores");
const {
  buildRedisDescriptor,
  createRedisConnection,
  normalizeQueueConfig,
} = require("../lib/connections");

const enabled = process.env.BULLMQ_EXTERNAL_BACKEND === "1";

function envBoolean(name, defaultValue = false) {
  const value = process.env[name];
  if (value === undefined || value === "") {
    return defaultValue;
  }
  return ["1", "true", "yes", "on"].includes(String(value).toLowerCase());
}

function queueName() {
  const deployment = process.env.BULLMQ_DEPLOYMENT_NAME || "external";
  return `basecasts-${deployment}-${process.pid}-${Date.now()}`;
}

function externalQueueNode(name, id = "queue") {
  if ((process.env.BULLMQ_BACKEND || "redis") === "postgres") {
    // PostgreSQL has no topology dimension: no Cluster, no Sentinel, and the
    // Redis key prefix is ignored, so those variables have no counterpart
    // here. What it adds instead is the database, schema, pool size and
    // migration switch.
    return {
      id,
      type: "bullmq-queue-server",
      name,
      backend: "postgres",
      address: process.env.BULLMQ_HOST || "127.0.0.1",
      port: process.env.BULLMQ_PORT || "5432",
      database: process.env.BULLMQ_DATABASE || "",
      username: process.env.BULLMQ_USERNAME || "",
      schema: process.env.BULLMQ_SCHEMA || "",
      max: process.env.BULLMQ_POOL_MAX || "",
      migrate: envBoolean("BULLMQ_MIGRATE", true),
      tls: envBoolean("BULLMQ_TLS", false),
      tlsRejectUnauthorized: envBoolean("BULLMQ_TLS_REJECT_UNAUTHORIZED", true),
      tlsServerName: process.env.BULLMQ_TLS_SERVER_NAME || "",
    };
  }
  const mode = process.env.BULLMQ_REDIS_MODE || "single";
  return {
    id,
    type: "bullmq-queue-server",
    name,
    deployment: mode,
    address: process.env.BULLMQ_HOST || "127.0.0.1",
    port: process.env.BULLMQ_PORT || "6379",
    clusterNodes: process.env.BULLMQ_CLUSTER_NODES || "",
    sentinels: process.env.BULLMQ_SENTINELS || "",
    sentinelMasterName: process.env.BULLMQ_SENTINEL_MASTER_NAME || "",
    username: process.env.BULLMQ_USERNAME || "",
    sentinelUsername: process.env.BULLMQ_SENTINEL_USERNAME || "",
    tls: envBoolean("BULLMQ_TLS", false),
    sentinelTls: envBoolean("BULLMQ_SENTINEL_TLS", false),
    tlsRejectUnauthorized: envBoolean("BULLMQ_TLS_REJECT_UNAUTHORIZED", true),
    prefix: process.env.BULLMQ_QUEUE_PREFIX || "",
  };
}

function externalCredentials() {
  return {
    password: process.env.BULLMQ_PASSWORD || "",
    sentinelPassword: process.env.BULLMQ_SENTINEL_PASSWORD || "",
  };
}

// An observer (test/helpers/stores.js) connected to the deployment under test with the same
// settings the config node uses, to see from the server's side that an events read is live.
// The connection is built by the package's own normalization. For Redis, its descriptor gives
// hostname lookup, TLS, Sentinel discovery through BULLMQ_SENTINELS and the cluster's default
// "{bull}" prefix, with retries bounded so a stopped store cannot keep it reconnecting.
async function externalEventsObserver() {
  const config = normalizeQueueConfig(
    externalQueueNode("observer"),
    externalCredentials(),
  );
  if (config.backend === "postgres") {
    // The config node's own connection settings (TLS server name, connect timeout), minus the
    // BullMQ-only fields that pg.Client does not take.
    const { Client } = require("pg");
    const { schema, max, migrate, ...connection } = config.postgres;
    return connectedPostgresObserver(new Client(connection));
  }
  const { kind, startupNodes, options } = buildRedisDescriptor(
    config,
    "producer",
  );
  if (kind === "cluster") {
    options.clusterRetryStrategy = BOUNDED_RETRY;
    options.redisOptions.retryStrategy = BOUNDED_RETRY;
  } else {
    options.retryStrategy = BOUNDED_RETRY;
    options.sentinelRetryStrategy = BOUNDED_RETRY;
  }
  return readyRedisObserver(
    createRedisConnection({ kind, startupNodes, options }, require("ioredis")),
    { prefix: config.prefix, blocked: 3 },
  );
}

test(
  "external backend deployment verifies scheduling, cancellation, and telemetry",
  { skip: !enabled, timeout: 120000 },
  async () => {
    const name = queueName();
    const $ = scope("dep");
    const nr = await startNodeRed({
      nodeArgs: [
        "--require",
        path.join(__dirname, "helpers", "otel-recorder.js"),
      ],
    });
    try {
      await nr.deploy(
        flow(
          {
            ...externalQueueNode(name, $("queue")),
            telemetry: true,
            telemetryMetrics: true,
            credentials: externalCredentials(),
          },
          {
            ...externalQueueNode(`${name}-cancel`, $("cancel-queue")),
            credentials: externalCredentials(),
          },
          through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
          {
            id: $("run"),
            type: "bullmq run",
            queue: $("queue"),
            completionMode: "immediate",
            ackTimeout: 300000,
            concurrency: 1,
            wires: [[$("run-out")]],
          },
          debug($("run-out")),
          through($, "cancel-cmd", {
            type: "bullmq cmd",
            queue: $("cancel-queue"),
          }),
          // Every active job is shown, and only the retry job is cancelled by the flow itself:
          // the switch hands "cancel every attempt" (each of its two attempts) to cancelJob.
          {
            id: $("cancel-run"),
            type: "bullmq run",
            queue: $("cancel-queue"),
            completionMode: "manual",
            ackTimeout: 300000,
            concurrency: 2,
            wires: [[$("active-out"), $("cancel-switch")]],
          },
          debug($("active-out")),
          {
            id: $("cancel-switch"),
            type: "switch",
            property: "payload",
            propertyType: "msg",
            rules: [{ t: "eq", v: "cancel every attempt", vt: "str" }],
            checkall: "true",
            outputs: 1,
            wires: [[$("cancel-one")]],
          },
          {
            id: $("cancel-one"),
            type: "bullmq job",
            action: "cancelJob",
            wires: [[$("cancel-one-out")]],
          },
          debug($("cancel-one-out")),
          through($, "cancel-all", {
            type: "bullmq job",
            action: "cancelAllJobs",
          }),
          // Reports the final failures of the cancel queue.
          {
            id: $("events"),
            type: "bullmq events",
            queue: $("cancel-queue"),
            events: "delayed,failed",
            wires: [[$("events-out")]],
          },
          debug($("events-out")),
        ),
      );
      // The final failed events asserted below are lost if they are written before the
      // events node's stream read is live. Prove that first, with a delayed probe job that
      // the cancel worker never picks up.
      await proveEventsLive($, nr, { delay: 600000 }, "delayed", {
        observer: await externalEventsObserver(),
        queue: `${name}-cancel`,
        cmd: "cancel-cmd",
      });

      // Everything below is armed before the add, after one cursor: only records the add
      // causes count. Spans and metric points are scoped to the tested queue.
      const beforeAdd = nr.mark();
      const ran = nr.waitFor("debug", (d) => d.id === $("run-out"), {
        ms: 10000,
        after: beforeAdd,
      });
      const forQueue = (r) => r.attributes?.["bullmq.queue.name"] === name;
      const telemetry = [
        otel(
          nr,
          (r) =>
            r.kind === "metric" &&
            r.name === "bullmq.jobs.completed" &&
            forQueue(r),
          beforeAdd,
        ),
        otel(
          nr,
          (r) => r.kind === "span" && r.name.startsWith(`add ${name}.`),
          beforeAdd,
        ),
        otel(
          nr,
          (r) => r.kind === "span" && r.name === `process ${name}`,
          beforeAdd,
        ),
        otel(
          nr,
          (r) =>
            r.kind === "metric" &&
            r.name === "bullmq.job.duration" &&
            forQueue(r),
          beforeAdd,
        ),
      ];
      const [[output], added] = await Promise.all([
        Promise.all([ran, ...telemetry]),
        request(nr, $, "cmd", {
          cmd: "add",
          payload: "docker deployment payload",
          jobopts: { removeOnComplete: true },
        }),
      ]);
      assert.equal(added.payload.name, "default");
      assert.equal(output.data.msg.payload, "docker deployment payload");

      const scheduled = await request(nr, $, "cmd", {
        cmd: "upsertJobScheduler",
        schedulerId: "gateway-FCC23DFFFE0AA2A8",
        repeat: { pattern: "30 9,19,29,39,49,59 * * * *", tz: "UTC" },
        template: {
          name: "default",
          data: { payload: "gateway-FCC23DFFFE0AA2A8" },
          opts: { removeOnComplete: true },
        },
      });
      assert.equal(scheduled.payload.name, "default");

      const fetched = await request(nr, $, "cmd", {
        cmd: "getJobScheduler",
        schedulerId: "gateway-FCC23DFFFE0AA2A8",
      });
      const scheduler = fetched.payload;
      assert.equal(scheduler.key, "gateway-FCC23DFFFE0AA2A8");
      if (scheduler.next) {
        const next = new Date(scheduler.next);
        assert.equal(next.getSeconds(), 30);
        assert.ok([9, 19, 29, 39, 49, 59].includes(next.getMinutes()));
      }

      const removed = await request(nr, $, "cmd", {
        cmd: "removeJobScheduler",
        schedulerId: "gateway-FCC23DFFFE0AA2A8",
      });
      assert.equal(removed.payload, true);

      // An `every` scheduler delivers a job on this topology: armed before the upsert, with
      // its own cursor. The template data reaches the worker and the job carries the id.
      const beforeEvery = nr.mark();
      const [everyRun, everyScheduled] = await Promise.all([
        // Only this scheduler's job: a late delivery of the cron scheduler above is not it.
        nr.waitFor(
          "debug",
          (d) =>
            d.id === $("run-out") &&
            d.msg.job?.id.startsWith("repeat:deployment-every:"),
          { ms: 20000, after: beforeEvery },
        ),
        request(nr, $, "cmd", {
          cmd: "upsertJobScheduler",
          schedulerId: "deployment-every",
          repeat: { every: 500, limit: 1 },
          template: {
            name: "tick",
            data: { payload: "every delivery" },
            opts: { removeOnComplete: true },
          },
        }),
      ]);
      assert.equal(everyScheduled.payload.name, "tick");
      assert.equal(everyRun.data.msg.payload, "every delivery");
      assert.equal(everyRun.data.msg.job.name, "tick");
      assert.ok(
        everyRun.data.msg.job.id.startsWith("repeat:deployment-every:"),
      );
      const everyRemoved = await request(nr, $, "cmd", {
        cmd: "removeJobScheduler",
        schedulerId: "deployment-every",
      });
      assert.equal(everyRemoved.payload, true);

      // cancelJob aborts each live retry attempt: the flow cancels both attempts of the job.
      // The events node reports each final failure; a wait is armed before the command that
      // causes it, with a cursor, and matches the job's explicit id.
      const failedJob = (jobId, after) =>
        nr.waitFor(
          "debug",
          (d) =>
            d.id === $("events-out") &&
            d.msg.topic === "failed" &&
            d.msg.payload.jobId === jobId,
          { ms: 20000, after },
        );
      const beforeRetry = nr.mark();
      const [retryCancellations] = await Promise.all([
        collect(nr, $("cancel-one-out"), 2, {
          ms: 20000,
          after: beforeRetry,
        }),
        failedJob("retry-job", beforeRetry),
        request(nr, $, "cancel-cmd", {
          cmd: "add",
          payload: "cancel every attempt",
          jobopts: { jobId: "retry-job", attempts: 2, removeOnFail: false },
        }),
      ]);
      assert.deepEqual(
        retryCancellations.map((rec) => rec.data.msg.payload),
        [true, true],
      );

      // cancelAllJobs aborts every active job of the worker.
      const beforeBatch = nr.mark();
      const cancelAllOutput = nr.waitFor(
        "debug",
        (d) => d.id === $("cancel-all-out"),
        { ms: 20000, after: beforeBatch },
      );
      // The batch is added and both jobs go active, then cancelAllJobs is sent with its own
      // cursor, armed first: both batch jobs must then fail.
      async function addBatchThenCancelAll() {
        const [[firstActive]] = await Promise.all([
          collect(nr, $("active-out"), 2, { ms: 20000, after: beforeBatch }),
          request(nr, $, "cancel-cmd", {
            cmd: "addBulk",
            payload: [
              {
                name: "first",
                data: { payload: "first" },
                opts: { jobId: "batch-1" },
              },
              {
                name: "second",
                data: { payload: "second" },
                opts: { jobId: "batch-2" },
              },
            ],
          }),
        ]);
        const beforeCancelAll = nr.mark();
        await Promise.all([
          failedJob("batch-1", beforeCancelAll),
          failedJob("batch-2", beforeCancelAll),
          nr.send($("cancel-all-in"), firstActive.data.msg),
        ]);
      }
      const [cancelAll] = await Promise.all([
        cancelAllOutput,
        addBatchThenCancelAll(),
      ]);
      assert.equal(cancelAll.data.msg.payload, true);

      // Three jobs ended failed: the retry job once, after its last attempt, and both batch
      // jobs.
      const counts = await request(nr, $, "cancel-cmd", {
        cmd: "getJobCounts",
        types: ["failed"],
      });
      assert.equal(counts.payload.failed, 3);
    } finally {
      await nr.stop();
    }
  },
);

// ioredis 6 negotiates RESP3 by default and the package never sets `protocol`. CLIENT LIST shows
// what each package-owned socket negotiated, on every Redis topology: the producer, the worker
// and its blocking duplicate, the events client and its blocking reader, and the FlowProducer.
// One deployed flow, built up in four stages on four queues so each stage's sockets are the
// sockets of the nodes added in it. A separate admin connection (named below) lists the sockets
// of every data node; it, replica links and Sentinel monitoring links are not package sockets.
const ADMIN_NAME = "resp-admin";
// ioredis opens a short-lived Cluster slot-refresh connection with protocol 2 on purpose
// (cluster/index.js getInfoFromNode) and names it so. It is the only socket left out. Every
// other new socket, including a client whose last command is `cluster|info`, must be RESP3.
const CLUSTER_REFRESHER = "ioredis-cluster(refresher)";

async function packageSockets(client) {
  const rows = [];
  for (const dataNode of client.nodes ? client.nodes("all") : [client]) {
    for (const line of (await dataNode.client("LIST")).split("\n")) {
      if (line) {
        const field = (key) =>
          line.match(new RegExp(`(?:^| )${key}=(\\S*)`))?.[1];
        rows.push({
          key: `${dataNode.options.host}:${dataNode.options.port}:${field("id")}`,
          name: field("name"),
          cmd: field("cmd"),
          flags: field("flags"),
          resp: field("resp"),
        });
      }
    }
  }
  return rows.filter(
    (row) =>
      !row.name.startsWith(ADMIN_NAME) &&
      !row.name.startsWith("sentinel-") &&
      !/[SM]/.test(row.flags),
  );
}

// The master accepts only TLS. With plaintext discovery, the data connection
// must still use TLS, or the add below fails.
test(
  "sentinel deployment: data TLS with plaintext Sentinel discovery reaches the TLS-only master",
  {
    skip:
      !enabled || !process.env.BULLMQ_PLAIN_SENTINEL
        ? "needs the sentinel-tls deployment"
        : false,
    timeout: 60000,
  },
  async () => {
    const name = queueName();
    const $ = scope("plain-sentinel");
    const nr = await startNodeRed();
    try {
      await nr.deploy(
        flow(
          {
            ...externalQueueNode(name, $("queue")),
            sentinels: process.env.BULLMQ_PLAIN_SENTINEL,
            sentinelTls: false,
            credentials: externalCredentials(),
          },
          through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
        ),
      );
      const added = await request(nr, $, "cmd", {
        cmd: "add",
        payload: "over TLS",
        jobopts: { removeOnComplete: true },
      });
      assert.equal(added.payload.name, "default");
    } finally {
      await nr.stop();
    }
  },
);

test(
  "redis deployment: every package socket negotiates RESP3",
  {
    skip:
      !enabled || (process.env.BULLMQ_BACKEND || "redis") !== "redis"
        ? "needs a Redis deployment"
        : false,
    timeout: 180000,
  },
  async (t) => {
    const base = `resp3-${process.env.BULLMQ_DEPLOYMENT_NAME || "external"}-${process.pid}`;
    const $ = scope("resp");
    const config = normalizeQueueConfig(
      externalQueueNode(base),
      externalCredentials(),
    );
    const { kind, startupNodes, options } = buildRedisDescriptor(
      config,
      "producer",
    );
    const adminOptions = kind === "cluster" ? options.redisOptions : options;
    adminOptions.connectionName = ADMIN_NAME;
    if (kind === "cluster") {
      options.clusterRetryStrategy = BOUNDED_RETRY;
    }
    adminOptions.retryStrategy = BOUNDED_RETRY;
    const admin = createRedisConnection(
      { kind, startupNodes, options },
      require("ioredis"),
    );
    const observer = await readyRedisObserver(admin, {
      prefix: config.prefix,
      blocked: 2,
    });
    let nr;
    const queueNode = (name) => ({
      ...externalQueueNode(name, $("queue")),
      credentials: externalCredentials(),
    });
    const cmd = through($, "cmd", { type: "bullmq cmd", queue: $("queue") });
    const run = [
      {
        id: $("run"),
        type: "bullmq run",
        queue: $("queue"),
        completionMode: "immediate",
        concurrency: 1,
        wires: [[$("run-out")]],
      },
      debug($("run-out")),
    ];
    const events = [
      {
        id: $("events"),
        type: "bullmq events",
        queue: $("queue"),
        events: "completed,delayed",
        wires: [[$("events-out")]],
      },
      debug($("events-out")),
    ];
    const flowNode = through($, "flow", {
      type: "bullmq flow",
      queue: $("queue"),
    });
    // Each stage deploys a new flow on a new queue, so the sockets that are new since just
    // before the deploy (by node and CLIENT LIST id) are that stage's own. ioredis's named
    // Cluster slot refresher is left out (see CLUSTER_REFRESHER). Every other new socket must be
    // RESP3, and each role must have its socket.
    const roleSockets = {
      producer: (row) => /^eval(sha)?$/.test(row.cmd),
      "worker blocking": (row) => /^(bzpopmin|blmove)$/.test(row.cmd),
      "events reader": (row) => row.cmd === "xread",
      flow: (row) => row.cmd === "exec",
    };
    let before = new Set();
    // CLIENT LIST may be unsupported (AWS MemoryDB): the functional steps still run.
    let listSupported = true;
    const markBefore = async () => {
      try {
        const rows = await packageSockets(admin);
        before = new Set(rows.map((row) => row.key));
        // CLIENT LIST has the resp field from Redis 7.0. MemoryDB on Redis OSS 6.2 lists
        // clients without it, so the protocol check is not possible there.
        if (
          process.env.BULLMQ_DEPLOYMENT_NAME === "memorydb" &&
          rows.some((row) => row.resp === undefined)
        ) {
          listSupported = false;
          t.diagnostic("CLIENT LIST is unsupported here: no resp field");
        }
      } catch (err) {
        if (!CLIENT_LIST_UNSUPPORTED.test(err.message)) {
          throw err;
        }
        listSupported = false;
        t.diagnostic(`CLIENT LIST is unsupported here: ${err.message}`);
      }
    };
    // `another` causes one more event (a second job). A role socket may be missing in the
    // first snapshot because a blocked read is between two calls; the extra event proves the
    // loop ran again, and the snapshot is taken once more. No polling.
    const expectRoles = async (stage, minimums, another) => {
      if (!listSupported) {
        return;
      }
      const snapshot = async () =>
        (await packageSockets(admin)).filter(
          (row) =>
            !before.has(row.key) && !row.name.startsWith(CLUSTER_REFRESHER),
        );
      // Every eligible socket of EVERY snapshot must be RESP3, so a socket that closes
      // between the two snapshots is still checked. The retry only serves role presence.
      const snapshots = [await snapshot()];
      const short = () =>
        Object.entries(minimums).some(
          ([role, min]) =>
            snapshots.at(-1).filter(roleSockets[role]).length < min,
        );
      if (another && short()) {
        await another();
        snapshots.push(await snapshot());
      }
      const fresh = snapshots.at(-1);
      const detail = JSON.stringify(
        snapshots.map((rows) =>
          rows.map(({ name, cmd, flags, resp }) => ({
            name,
            cmd,
            flags,
            resp,
          })),
        ),
      );
      for (const [role, min] of Object.entries(minimums)) {
        const sockets = fresh.filter(roleSockets[role]);
        assert.ok(
          sockets.length >= min,
          `${stage}: expected at least ${min} ${role} socket(s), saw ${sockets.length}: ${detail}`,
        );
      }
      for (const socket of snapshots.flat()) {
        assert.equal(
          socket.resp,
          "3",
          `${stage}: socket name=${socket.name} cmd=${socket.cmd}: ${detail}`,
        );
      }
      return fresh;
    };
    const completed = (jobId, after) =>
      nr.waitFor(
        "debug",
        (d) =>
          d.id === $("events-out") &&
          d.msg.topic === "completed" &&
          String(d.msg.payload.jobId) === jobId,
        { ms: 15000, after },
      );
    const ran = (jobId, after) =>
      nr.waitFor(
        "debug",
        (d) => d.id === $("run-out") && d.msg.job?.id === jobId,
        { ms: 15000, after },
      );
    const live = (queue) =>
      proveEventsLive($, nr, { delay: 600000 }, "delayed", {
        observer: {
          isLive: (name) => observer.isLive(name),
          close: async () => {},
        },
        queue,
      });
    try {
      nr = await startNodeRed();
      // The producer.
      await markBefore();
      await nr.deploy(flow(queueNode(`${base}-1`), cmd));
      await request(nr, $, "cmd", {
        cmd: "add",
        payload: "p",
        jobopts: { jobId: "j1" },
      });
      await expectRoles("producer", { producer: 1 });

      // Adds the worker and its blocking duplicate: a second add-capable socket and one
      // blocked read.
      await markBefore();
      await nr.deploy(flow(queueNode(`${base}-2`), cmd, run));
      let mark = nr.mark();
      await Promise.all([
        ran("j2", mark),
        request(nr, $, "cmd", {
          cmd: "add",
          payload: "p",
          jobopts: { jobId: "j2" },
        }),
      ]);
      const workerStage = await expectRoles(
        "worker",
        { producer: 2, "worker blocking": 1 },
        async () => {
          const again = nr.mark();
          await Promise.all([
            ran("j2b", again),
            request(nr, $, "cmd", {
              cmd: "add",
              payload: "p",
              jobopts: { jobId: "j2b" },
            }),
          ]);
        },
      );
      // Adds the events client (an idle socket) and its blocking reader.
      await markBefore();
      await nr.deploy(flow(queueNode(`${base}-3`), cmd, run, events));
      await live(`${base}-3`);
      mark = nr.mark();
      await Promise.all([
        completed("j3", mark),
        ran("j3", mark),
        request(nr, $, "cmd", {
          cmd: "add",
          payload: "p",
          jobopts: { jobId: "j3" },
        }),
      ]);
      const eventsStage = await expectRoles(
        "events",
        { producer: 2, "worker blocking": 1, "events reader": 1 },
        async () => {
          const again = nr.mark();
          await Promise.all([
            completed("j3b", again),
            request(nr, $, "cmd", {
              cmd: "add",
              payload: "p",
              jobopts: { jobId: "j3b" },
            }),
          ]);
        },
      );
      // QueueEvents holds two connections. Its blocking duplicate is the named reader: BullMQ
      // names it `...:qe`. Its original client sends no command of its own, so it is told
      // apart only on a single node, where it adds an unnamed idle socket (the ready check).
      // A Cluster client opens no data socket until it sends a command, so there the reader's
      // name is the attribute to check.
      assert.ok(
        !eventsStage || eventsStage.some((row) => row.name.endsWith(":qe")),
        `events: the QueueEvents reader connection is not named: ${JSON.stringify(eventsStage)}`,
      );
      const unnamed = (rows) => rows.filter((row) => row.name === "").length;
      if (kind !== "cluster" && eventsStage && workerStage) {
        assert.ok(
          unnamed(eventsStage) >= unnamed(workerStage) + 1,
          `events: the idle events client socket is missing: ${JSON.stringify(eventsStage)}`,
        );
      }

      // Adds the FlowProducer.
      await markBefore();
      await nr.deploy(flow(queueNode(`${base}-4`), cmd, run, events, flowNode));
      await live(`${base}-4`);
      mark = nr.mark();
      const [, , reply] = await Promise.all([
        completed("flow-child", mark),
        completed("flow-parent", mark),
        request(nr, $, "flow", {
          payload: {
            name: "parent",
            queueName: `${base}-4`,
            data: { payload: "pp" },
            opts: { jobId: "flow-parent" },
            children: [
              {
                name: "child",
                queueName: `${base}-4`,
                data: { payload: "cc" },
                opts: { jobId: "flow-child" },
              },
            ],
          },
        }),
      ]);
      assert.equal(reply.payload.job.id, "flow-parent");
      await expectRoles(
        "flow",
        { producer: 2, "worker blocking": 1, "events reader": 1, flow: 1 },
        async () => {
          const again = nr.mark();
          await Promise.all([
            completed("j4b", again),
            request(nr, $, "cmd", {
              cmd: "add",
              payload: "p",
              jobopts: { jobId: "j4b" },
            }),
          ]);
        },
      );
    } finally {
      try {
        await nr?.stop();
      } finally {
        await observer.close();
      }
    }
    if (!listSupported) {
      t.skip(
        "CLIENT LIST is unsupported on this deployment; the protocol check was skipped",
      );
    }
  },
);
