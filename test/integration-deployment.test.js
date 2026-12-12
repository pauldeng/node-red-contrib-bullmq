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
  proveEventsLive,
  request,
  scope,
  through,
} = require("./helpers/live");
const { startNodeRed } = require("./helpers/node-red");
const {
  BOUNDED_RETRY,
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
    { prefix: config.prefix },
  );
}

// The next recorded OpenTelemetry span or metric point after cursor `after` that `match` accepts.
function otel(nr, match, after, ms = 10000) {
  return nr.waitFor(
    "log",
    (line) => {
      if (!line.startsWith("otel:")) {
        return false;
      }
      try {
        return match(JSON.parse(line.slice("otel:".length)));
      } catch {
        return false;
      }
    },
    { ms, after },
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
