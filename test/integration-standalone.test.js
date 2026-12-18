// Live Node-RED flows against a real Redis and a real PostgreSQL container, on the real
// Node-RED harness (test/helpers/node-red.js): a child process observed only through the admin
// API and /comms. One Node-RED child and one store per backend serve the whole file, and each
// test deploys its own flow into it; the Redis restart test needs its own store and child.
//
// Observation: debug records, status records, Catch nodes, and an out-of-band inspector Queue
// (test/helpers/stores.js) for store state. Dynamic messages (a jobId, bull.ackId, msg.cmd)
// are sent through `http in` nodes (httpIn in test/helpers/flows.js). Every node id carries a
// per-test prefix, because /comms batches records and a late record of the previous test must
// never match.
const assert = require("node:assert/strict");
const { once } = require("node:events");
const fs = require("node:fs");
const net = require("node:net");
const path = require("node:path");
const { setTimeout: delay } = require("node:timers/promises");
const test = require("node:test");
const { Queue } = require("bullmq");
const vm = require("node:vm");

const { serializeJob } = require("../lib/serialization");
const { serializeScheduler } = require("../lib/scheduler");
const { catchNode, debug, fence, flow, httpIn } = require("./helpers/flows");
const {
  collect,
  createLiveSuite,
  logFence,
  otel,
  proveEventsLive,
  request,
  scope,
  through,
} = require("./helpers/live");
const Redis = require("ioredis");
const { runExitChild } = require("./helpers/exit-child");
const { startNodeRed } = require("./helpers/node-red");
const { ADAPTERS, REDIS_ADAPTER } = require("./helpers/stores");

const enabled = process.env.BULLMQ_INTEGRATION === "1";

// What the Debug node reports for an undefined msg.payload (a command that returns nothing).
const UNDEFINED = { __enc__: true, type: "undefined" };

// A reply as plain JSON: the Debug node reports a property that is undefined (BullMQ leaves
// some in opts) as the UNDEFINED marker, which JSON would simply drop.
function asJson(value) {
  if (Array.isArray(value)) {
    return value.map(asJson);
  }
  if (value && typeof value === "object") {
    return Object.fromEntries(
      Object.entries(value)
        .filter(
          ([, item]) => !(item && item.__enc__ && item.type === "undefined"),
        )
        .map(([key, item]) => [key, asJson(item)]),
    );
  }
  return value;
}

// The public reply shapes (lib/serialization.js, lib/scheduler.js) as both live backends fill
// them for a delayed job and a cron scheduler. Any other key would be a leaked internal.
const JOB_KEYS = [
  "attemptsMade",
  "attemptsStarted",
  "data",
  "delay",
  "id",
  "name",
  "opts",
  "priority",
  "progress",
  "queueName",
  "returnvalue",
  "stacktrace",
  "timestamp",
];
// "delay" is present only on a job that has one.
function assertJobShape(reply, extra = []) {
  assert.deepEqual(
    Object.keys(reply)
      .filter((key) => key !== "delay")
      .sort(),
    [...JOB_KEYS.filter((key) => key !== "delay"), ...extra].sort(),
  );
}
// A job reply that may carry the record of an earlier run: every key is public, and the core
// fields are all there.
const JOB_RUN_KEYS = [
  "failedReason",
  "finishedOn",
  "processedOn",
  "parentKey",
  "deduplicationId",
];
function assertPublicJob(reply) {
  const keys = Object.keys(reply);
  assert.deepEqual(
    keys.filter((key) => ![...JOB_KEYS, ...JOB_RUN_KEYS].includes(key)),
    [],
  );
  assert.deepEqual(
    JOB_KEYS.filter((key) => key !== "delay" && !keys.includes(key)),
    [],
  );
}
const SCHEDULER_KEYS = [
  "iterationCount",
  "key",
  "name",
  "next",
  "offset",
  "pattern",
  "startDate",
  "tz",
];

// Asserts that a job no longer exists. A failing assert.equal on a live BullMQ Job makes
// node:assert inspect the Job (with its Queue and Redis client) and diff that text; on a
// long-lived queue the diff takes gigabytes of memory. So only the identity is compared.
async function assertJobGone(queue, jobId) {
  const job = await queue.getJob(jobId);
  assert.ok(job === undefined, `job ${jobId} still exists (${job?.id})`);
}

// One store and one Node-RED child per backend (test/helpers/live.js), started by the first
// test that needs them and stopped once by the file-level hook it registers.
const { liveTest: sharedLiveTest } = createLiveSuite((adapter) =>
  adapter.start(),
);

// Why a backend is not running, rather than a bare boolean: a suite that
// quietly shrinks to one backend still reports "passed", which is exactly the
// silence this returns a reason to avoid.
function skipFor(adapter) {
  if (!enabled) {
    return "set BULLMQ_INTEGRATION=1 to run";
  }
  return adapter.unavailable();
}

// Every test below runs against both backends. The store, the config node
// shape, the credentials and the inspector Queue all come from the adapter;
// the bodies are backend-neutral.
function liveTest(adapter, name, options, body) {
  sharedLiveTest(
    adapter,
    `${adapter.name}: ${name}`,
    { skip: skipFor(adapter), ...options },
    (shared) => body({ adapter, ...shared }),
  );
}

// A live test of the full tier: it also needs BULLMQ_INTEGRATION_FULL=1 (npm run test:full).
function fullTest(adapter, name, options, body) {
  liveTest(
    adapter,
    name,
    {
      ...options,
      skip:
        skipFor(adapter) ||
        (process.env.BULLMQ_INTEGRATION_FULL === "1"
          ? false
          : "set BULLMQ_INTEGRATION_FULL=1 to run (npm run test:full does)"),
    },
    body,
  );
}

// The config node's credentials travel in the deploy body, never in the flow itself.
function queueNode(adapter, store, id, name, extra = {}) {
  return {
    ...adapter.queueConfig(id, name, store, extra),
    credentials: adapter.credentials(store).queue,
  };
}

// The flow of the acknowledgement tests: a manual worker, a bullmq job node that takes its
// action from msg.cmd, and an events node that reports each job's outcome.
function ackFlow(adapter, store, $, queueName, ackTimeout = 300000) {
  return flow(
    queueNode(adapter, store, $("queue"), queueName),
    through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
    {
      id: $("events"),
      type: "bullmq events",
      queue: $("queue"),
      // "delayed" exists only for the subscription probe.
      events: "delayed,completed,failed",
      wires: [[$("events-out")]],
    },
    debug($("events-out")),
    {
      id: $("run"),
      type: "bullmq run",
      queue: $("queue"),
      completionMode: "manual",
      ackTimeout,
      concurrency: 1,
      wires: [[$("active")]],
    },
    debug($("active")),
    through($, "job", { type: "bullmq job", action: "complete" }),
    fence($("fence")),
  );
}

// Two bullmq job nodes get the same acknowledgement from one output: moveToDelayed first (it
// awaits the backend), then complete. Only one of them may settle the job.
for (const adapter of ADAPTERS) {
  liveTest(
    adapter,
    "two actions on one acknowledgement: the second is rejected while the first is in flight",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("ackrace");
      const queueName = "ackracecasts";
      const inspector = adapter.inspectorQueue(queueName, store);
      inspector.on("error", () => {});
      try {
        await nr.deploy(
          flow(
            // ackFlow is a complete flow: drop its tab, flow() adds one.
            ackFlow(adapter, store, $, queueName).filter(
              (n) => n.type !== "tab",
            ),
            httpIn($("race-in"), [$("race-delay"), $("race-complete")]),
            {
              id: $("race-delay"),
              type: "bullmq job",
              action: "moveToDelayed",
              wires: [[$("race-out")]],
            },
            {
              id: $("race-complete"),
              type: "bullmq job",
              action: "complete",
              wires: [[$("race-out")]],
            },
            debug($("race-out")),
            catchNode(
              $("race-catch"),
              [$("race-delay"), $("race-complete")],
              [$("race-err")],
            ),
            debug($("race-err")),
          ),
        );
        await proveEventsLive($, nr, { delay: 600000 }, "delayed", {
          observer: await adapter.eventsObserver(store),
          queue: queueName,
        });
        const ack = ackHelpers(nr, $, inspector);
        const active = await ack.activate("race");
        const after = nr.mark();
        const [settled, rejected] = await Promise.all([
          nr.waitFor("debug", (d) => d.id === $("race-out"), { after }),
          nr.waitFor("debug", (d) => d.id === $("race-err"), { after }),
          nr.send($("race-in"), { ...active, delay: 600000 }),
        ]);
        assert.equal(settled.data.msg.payload, true, "moveToDelayed settled");
        assert.match(rejected.data.msg.error.message, /already being settled/);
        assert.equal(await ack.state("race"), "delayed");
      } finally {
        await inspector.close();
      }
    },
  );
}

// A lost job lock fails the acknowledgement of that worker only: a job with the same id on
// another queue keeps its own. The lock is deleted in Redis; BullMQ notices at its next renewal
// (half the 30 s lock duration).
fullTest(
  REDIS_ADAPTER,
  "a lost job lock fails that job's acknowledgement and no other",
  { timeout: 90000 },
  async ({ store, nr }) => {
    const $a = scope("locka");
    const $b = scope("lockb");
    const inspectorA = REDIS_ADAPTER.inspectorQueue("lockacasts", store);
    const inspectorB = REDIS_ADAPTER.inspectorQueue("lockbcasts", store);
    inspectorA.on("error", () => {});
    inspectorB.on("error", () => {});
    const redis = new Redis({ host: "127.0.0.1", port: store.port });
    try {
      await nr.deploy(
        flow(
          // Each ackFlow is a complete flow: drop its tab, flow() adds one.
          ...[
            ackFlow(REDIS_ADAPTER, store, $a, "lockacasts"),
            ackFlow(REDIS_ADAPTER, store, $b, "lockbcasts"),
          ].map((nodes) => nodes.filter((n) => n.type !== "tab")),
        ),
      );
      for (const [$, queue] of [
        [$a, "lockacasts"],
        [$b, "lockbcasts"],
      ]) {
        await proveEventsLive($, nr, { delay: 600000 }, "delayed", {
          observer: await REDIS_ADAPTER.eventsObserver(store),
          queue,
        });
      }
      const ackA = ackHelpers(nr, $a, inspectorA);
      const ackB = ackHelpers(nr, $b, inspectorB);
      const activeA = await ackA.activate("same");
      const activeB = await ackB.activate("same");

      // BullMQ emits lockRenewalFailed, then this error, in the same tick. The job is no longer
      // this worker's, so BullMQ cannot move it to failed: no failed event follows.
      const [, deleted] = await Promise.all([
        nr.waitFor(
          "log",
          (line) =>
            line.includes(`[bullmq run:${$a("run")}]`) &&
            line.includes("could not renew lock for job same"),
          { ms: 40000, after: nr.mark() },
        ),
        redis.del("bull:lockacasts:same:lock"),
      ]);
      assert.equal(deleted, 1);

      await assert.rejects(
        ackA.act(activeA, "updateData", { jobData: "stale" }),
        /stale, or already-settled/,
      );
      await assert.rejects(
        ackA.act(activeA, "complete"),
        /stale, or already-settled/,
      );
      assert.notEqual((await inspectorA.getJob("same")).data, "stale");
      await ackB.complete(activeB, "same");
    } finally {
      redis.disconnect();
      await inspectorA.close();
      await inspectorB.close();
    }
  },
);

// Large, so a retrying job stays delayed until the test promotes it.
const BACKOFF_MS = 60000;

// Every wait is armed before the request that triggers it.
function ackHelpers(nr, $, inspector) {
  const nextActivation = async (jobId) =>
    (
      await nr.waitFor(
        "debug",
        (d) => d.id === $("active") && d.msg.bull.jobId === jobId,
        { after: nr.mark() },
      )
    ).data.msg;
  const finished = (jobId, event) =>
    nr.waitFor(
      "debug",
      (d) =>
        d.id === $("events-out") &&
        d.msg.topic === event &&
        String(d.msg.payload.jobId) === jobId,
      { after: nr.mark() },
    );
  const act = (active, cmd, fields = {}) =>
    request(nr, $, "job", { ...active, cmd, ...fields });
  return {
    nextActivation,
    finished,
    act,
    async activate(jobId, jobData = { payload: jobId }) {
      const [msg] = await Promise.all([
        nextActivation(jobId),
        request(nr, $, "cmd", {
          cmd: "add",
          jobData,
          jobopts: { jobId, removeOnComplete: false, removeOnFail: false },
        }),
      ]);
      // The job of an active activation carries no lock token or any other internal.
      assertPublicJob(msg.job);
      assert.equal(JSON.stringify(msg).includes("token"), false);
      return msg;
    },
    async state(jobId) {
      const job = await inspector.getJob(jobId);
      return await job.getState();
    },
    // Completing proves the acknowledgement was still open.
    async complete(active, jobId) {
      await Promise.all([
        finished(jobId, "completed"),
        act(active, "complete", { result: "done" }),
      ]);
      const job = await inspector.getJob(jobId);
      assert.equal(await job.getState(), "completed");
    },
    // BullMQ finishes a step transition only if the worker's failure handling finds the lock
    // released; any other settlement makes the worker emit "error", which logs [error] and turns
    // the run node red. The caller has already proved the handling ended (the worker took
    // another job). Checks the records since `start`.
    async assertRunHealthy(start) {
      const end = await logFence(nr, $("fence"));
      const window = nr.history(start, end);
      assert.deepEqual(
        window
          .filter((r) => r.kind === "log" && r.data.includes("[error]"))
          .map((r) => r.data),
        [],
      );
      assert.deepEqual(
        window
          .filter(
            (r) =>
              r.kind === "status" &&
              r.id === $("run") &&
              r.data.text === "disconnected",
          )
          .map((r) => r.data.text),
        [],
      );
    },
    // A settled acknowledgement is gone from the registry.
    async assertSettled(active) {
      await assert.rejects(act(active, "complete"), /Missing, stale/);
    },
  };
}

// The next record of debug node `id` after `previous` (a record), or the first of the deploy.
function nextFrom(nr, id, previous, ms) {
  return nr.waitFor("debug", (d) => d.id === id, {
    ms,
    after: previous?.seq,
  });
}

function readExampleFlow(relativePath) {
  return JSON.parse(
    fs.readFileSync(path.join(__dirname, "..", relativePath), "utf8"),
  );
}

function messageFromExampleFunction(exampleFlow, nodeId, msg) {
  const node = exampleFlow.find((candidate) => candidate.id === nodeId);
  assert.ok(node, `missing example function node ${nodeId}`);
  const script = new vm.Script(`(function(msg) { ${node.func}\n})(msg)`);
  return script.runInNewContext({ msg: { ...msg } }, { timeout: 1000 });
}

for (const adapter of ADAPTERS) {
  liveTest(
    adapter,
    "a default config node gives no old-schema warning",
    {},
    async ({ store, nr }) => {
      const $ = scope("noold");
      const start = nr.mark();
      await nr.deploy(
        flow(
          queueNode(adapter, store, $("queue"), "noldcasts"),
          through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
          fence($("fence")),
        ),
      );
      await request(nr, $, "cmd", { cmd: "add", payload: "x" });
      const settled = await logFence(nr, $("fence"));
      assert.deepEqual(
        nr
          .history(start, settled)
          .filter((r) => r.kind === "log" && /PostgreSQL schema/.test(r.data)),
        [],
      );
    },
  );
}

// Config-node normalization (lib/connections.js) rejects each of these before any I/O, so the
// rows are the same on both backends. A rejected config node logs its diagnostic at error level
// ("[error] [bullmq-queue-server:<label>] <message>"), and a bullmq cmd node that points at it
// shows "missing queue".
const REJECTED_CONFIGS = [
  [
    "no-memorydb",
    { deployment: "memorydb" },
    /Unsupported Redis deployment mode: memorydb/,
  ],
  [
    "plaintext-password",
    { password: "plaintext" },
    /must be stored in Node-RED credentials/,
  ],
  ["removed-mode-alias", { mode: "cluster" }, /Unsupported config field: mode/],
  [
    "cluster-prefix",
    {
      deployment: "cluster",
      clusterNodes: "redis.example.test:6379",
      prefix: "bull",
    },
    /Cluster BullMQ prefix must contain a Redis hash tag/,
  ],
  [
    "cluster-prefix-empty-tag",
    {
      deployment: "cluster",
      clusterNodes: "redis.example.test:6379",
      prefix: "{}{bull}",
    },
    /Cluster BullMQ prefix must contain a Redis hash tag/,
  ],
  [
    "redis-db-text",
    { db: "oops" },
    /Redis database must be a non-negative integer/,
  ],
  [
    "redis-db-negative",
    { db: "-1" },
    /Redis database must be a non-negative integer/,
  ],
  [
    "url-credentials",
    {
      deployment: "cluster",
      clusterNodes: "redis://user:secret@redis.example.test:6379",
    },
    /endpoint URLs cannot include credentials/,
  ],
  [
    "rediss-with-tls-off",
    {
      deployment: "cluster",
      clusterNodes: "rediss://redis.example.test:6379",
      tls: false,
    },
    /rediss:\/\/ endpoint requires TLS to be enabled/,
  ],
  [
    "redis-with-tls-on",
    {
      deployment: "cluster",
      clusterNodes: "redis://redis.example.test:6379",
      tls: true,
    },
    /redis:\/\/ endpoint requires TLS to be disabled/,
  ],
  [
    "rediss-sentinel-with-tls-off",
    {
      deployment: "sentinel",
      sentinelMasterName: "mymaster",
      sentinels: "rediss://sentinel.example.test:26379",
      sentinelTls: false,
    },
    /rediss:\/\/ endpoint requires Sentinel TLS to be enabled/,
  ],
  [
    "negative-keep-count",
    { removeOnComplete: "-1" },
    /removeOnComplete must be a non-negative whole number/,
  ],
  [
    "non-numeric-keep-count",
    { removeOnFail: "not-a-number" },
    /removeOnFail must be a non-negative whole number/,
  ],
  ["unknown-backend", { backend: "mongodb" }, /Unsupported backend: mongodb/],
  [
    "pg-removed-alias",
    { backend: "postgres", mode: "cluster" },
    /Unsupported config field: mode/,
  ],
  [
    "pg-plaintext-password",
    { backend: "postgres", password: "plaintext" },
    /must be stored in Node-RED credentials/,
  ],
  [
    "pg-pool-max-zero",
    { backend: "postgres", max: "0" },
    /pool max must be a positive whole number/i,
  ],
  [
    "pg-pool-max-negative",
    { backend: "postgres", max: "-1" },
    /pool max must be a positive whole number/i,
  ],
  [
    "pg-bad-port",
    { backend: "postgres", port: "70000" },
    /Invalid PostgreSQL port: 70000/,
  ],
  [
    "pg-no-queue-name",
    { backend: "postgres", name: "" },
    /BullMQ queue name is required/,
  ],
  ["redis-no-queue-name", { name: "" }, /BullMQ queue name is required/],
];

for (const adapter of ADAPTERS) {
  liveTest(
    adapter,
    "an invalid config node logs its diagnostic and its bullmq cmd node shows missing queue",
    {},
    async ({ nr }) => {
      const $ = scope("rejected");
      const start = nr.mark();
      await nr.deploy(
        flow(
          ...REJECTED_CONFIGS.flatMap(([key, settings]) => [
            {
              id: $(key),
              type: "bullmq-queue-server",
              name: `bad ${key}`,
              ...settings,
            },
            {
              id: $(`${key}-cmd`),
              type: "bullmq cmd",
              queue: $(key),
              wires: [[]],
            },
          ]),
          fence($("fence")),
        ),
      );
      const settled = await logFence(nr, $("fence"));
      const window = nr.history(start, settled);
      for (const [key, settings, diagnostic] of REJECTED_CONFIGS) {
        // Node-RED labels the line with the node type and id.
        const tag = `[bullmq-queue-server:${$(key)}]`;
        const logged = window.filter(
          (r) =>
            r.kind === "log" &&
            /\[error\]/.test(r.data) &&
            r.data.includes(tag),
        );
        assert.equal(logged.length, 1, `${key}: ${logged.map((r) => r.data)}`);
        assert.match(logged[0].data, diagnostic, key);
        assert.ok(
          window.some(
            (r) =>
              r.kind === "status" &&
              r.id === $(`${key}-cmd`) &&
              r.data.text === "missing queue",
          ),
          `${key}: the dependent bullmq cmd node shows missing queue`,
        );
      }
    },
  );
}

// Settings that must work although they look odd: a blank backend is Redis, blank keep counts keep
// every job, and a flow switched to PostgreSQL still carries its hidden Redis rows.
const TOLERATED_SETTINGS = {
  redis: { backend: "", removeOnComplete: "", removeOnFail: "" },
  postgres: {
    deployment: "cluster",
    clusterNodes: "not-even-a-valid-host-list::::",
    sentinelMasterName: "",
    prefix: "myprefix",
    max: "",
    removeOnComplete: "",
    removeOnFail: "",
  },
};

for (const adapter of ADAPTERS) {
  liveTest(
    adapter,
    "a config node with a blank backend, blank keep counts or stale hidden rows still runs jobs",
    {},
    async ({ store, nr }) => {
      const $ = scope("tolerated");
      const queueName = "tolerated";
      await nr.deploy(
        flow(
          queueNode(
            adapter,
            store,
            $("queue"),
            queueName,
            TOLERATED_SETTINGS[adapter.name],
          ),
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
        ),
      );
      const [ran, added] = await Promise.all([
        nr.waitFor("debug", (d) => d.id === $("run-out")),
        request(nr, $, "cmd", {
          cmd: "add",
          payload: "tolerated",
          jobopts: { jobId: "tolerated-1" },
        }),
      ]);
      assert.equal(ran.data.msg.bull.jobId, "tolerated-1");
      // Blank keep counts add no retention option (BullMQ keeps every job).
      const opts = asJson(added.payload.opts);
      assert.equal(Object.hasOwn(opts, "removeOnComplete"), false);
      assert.equal(Object.hasOwn(opts, "removeOnFail"), false);
    },
  );
}

// Raw job data that is falsy reaches the flow as it is, not as {}.
for (const adapter of ADAPTERS) {
  liveTest(
    adapter,
    "falsy job data reaches bullmq run unchanged",
    {},
    async ({ store, nr }) => {
      const $ = scope("falsy");
      await nr.deploy(
        flow(
          queueNode(adapter, store, $("queue"), "falsycasts"),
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
        ),
      );
      // BullMQ's PostgreSQL backend itself stores null job data as {}.
      const values =
        adapter.name === "redis" ? [false, 0, "", null] : [false, 0, ""];
      for (const value of values) {
        const after = nr.mark();
        const [ran] = await Promise.all([
          nr.waitFor("debug", (d) => d.id === $("run-out"), { after }),
          request(nr, $, "cmd", { cmd: "add", jobData: value }),
        ]);
        assert.equal(ran.data.msg.payload, value, JSON.stringify(value));
      }
    },
  );
}

// Job and scheduler ids are exact: " abc " and "abc" are two different ids.
for (const adapter of ADAPTERS) {
  liveTest(
    adapter,
    "removeJob and removeJobScheduler use the exact id, spaces included",
    {},
    async ({ store, nr }) => {
      const $ = scope("exactid");
      await nr.deploy(
        flow(
          queueNode(adapter, store, $("queue"), "exactidcasts"),
          through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
        ),
      );
      for (const jobId of ["abc", " abc "]) {
        await request(nr, $, "cmd", {
          cmd: "add",
          payload: jobId,
          jobopts: { jobId, delay: 600000 },
        });
      }
      await request(nr, $, "cmd", { cmd: "removeJob", jobId: " abc " });
      assert.equal(
        (await request(nr, $, "cmd", { cmd: "getJob", jobId: "abc" })).payload
          ?.id,
        "abc",
      );
      assert.equal(
        (await request(nr, $, "cmd", { cmd: "getJob", jobId: " abc " })).payload
          ?.id,
        undefined,
      );

      for (const schedulerId of ["abc", " abc "]) {
        await request(nr, $, "cmd", {
          cmd: "upsertJobScheduler",
          schedulerId,
          repeat: { every: 600000 },
          template: { name: "default", data: {} },
        });
      }
      await request(nr, $, "cmd", {
        cmd: "removeJobScheduler",
        schedulerId: " abc ",
      });
      const left = await request(nr, $, "cmd", { cmd: "getJobSchedulers" });
      assert.deepEqual(
        left.payload.map((scheduler) => scheduler.key),
        ["abc"],
      );
    },
  );
}

// Each message below is invalid before any queue call. The Catch node reports the diagnostic,
// and the store, read by the inspector Queue, stays empty.
const REJECTED_COMMANDS = [
  [
    "repeat on add",
    { cmd: "add", jobopts: { repeat: { pattern: "*/1 * * * *" } } },
    /upsertJobScheduler/,
  ],
  [
    "repeat inside an addBulk batch",
    {
      cmd: "addBulk",
      payload: [
        { name: "a", data: {}, opts: { jobId: "a" } },
        { name: "b", data: {}, opts: { repeat: { pattern: "*/5 * * * *" } } },
      ],
    },
    /upsertJobScheduler/,
  ],
  ...["1700000000000", {}, true, 1700000000000.5, 2 ** 53, -1].map(
    (timestamp) => [
      `getDelayedCount timestamp ${JSON.stringify(timestamp)}`,
      { cmd: "getDelayedCount", timestamp },
      /msg\.timestamp must be a whole number of epoch milliseconds/,
    ],
  ),
  [
    "a bare cron string as repeat",
    {
      cmd: "upsertJobScheduler",
      schedulerId: "heartbeat",
      repeat: "*/5 * * * *",
      template: { name: "heartbeat" },
    },
    /msg\.repeat.*BullMQ v6 repeat options object/,
  ],
  [
    "repeat.pattern with the removed utc field",
    {
      cmd: "upsertJobScheduler",
      schedulerId: "heartbeat",
      repeat: { pattern: "*/1 * * * *", utc: true },
      template: { name: "heartbeat" },
    },
    /repeat\.pattern and repeat\.tz/,
  ],
  ...[
    "count",
    "getRepeatableJobs",
    "getRepeatableJobByKey",
    "removeRepeatableByKey",
  ].map((cmd) => [
    `removed command ${cmd}`,
    { cmd },
    new RegExp(`Unsupported bullmq cmd: ${cmd}$`),
  ]),
  [
    "msg.command",
    { command: "getJobSchedulersCount" },
    /msg\.command is not supported/,
  ],
  [
    "msg.jobid",
    { cmd: "getJob", jobid: "job-1" },
    /msg\.jobid is not supported/,
  ],
  [
    "a legacy jobId as scheduler id",
    { cmd: "getJobScheduler", jobId: "legacy" },
    /scheduler id/i,
  ],
  [
    "setGlobalRateLimit without max",
    { cmd: "setGlobalRateLimit" },
    /msg\.max and msg\.duration are required/,
  ],
  ["removeJob without jobId", { cmd: "removeJob" }, /msg\.jobId is required/],
  [
    "removeJob with a blank jobId",
    { cmd: "removeJob", jobId: "   " },
    /msg\.jobId is required/,
  ],
  [
    "removeJob with jobId false",
    { cmd: "removeJob", jobId: false },
    /msg\.jobId is required/,
  ],
  [
    "removeJobScheduler with schedulerId 0",
    { cmd: "removeJobScheduler", schedulerId: 0 },
    /scheduler id/i,
  ],
  ["an unknown command", { cmd: "unknown" }, /Unsupported bullmq cmd/],
  [
    "an inherited property as command",
    { cmd: "constructor" },
    /Unsupported bullmq cmd/,
  ],
];

for (const adapter of ADAPTERS) {
  liveTest(
    adapter,
    "bullmq cmd rejects invalid input with its diagnostic and changes nothing in the store",
    {},
    async ({ store, nr }) => {
      const $ = scope("cmd-reject");
      const queueName = "cmd-reject";
      await withProducer(adapter, store, queueName, async (producer) => {
        await nr.deploy(
          flow(
            queueNode(adapter, store, $("queue"), queueName),
            through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
          ),
        );
        for (const [label, fields, diagnostic] of REJECTED_COMMANDS) {
          await assert.rejects(
            request(nr, $, "cmd", fields),
            diagnostic,
            label,
          );
        }
        assert.equal(await producer.getJobSchedulersCount(), 0);
        assert.deepEqual(
          plain(
            await producer.getJobCounts(
              "delayed",
              "waiting",
              "active",
              "completed",
              "failed",
            ),
          ),
          { delayed: 0, waiting: 0, active: 0, completed: 0, failed: 0 },
        );
      });
    },
  );
}

// A listener that accepts a connection and destroys it at once: Redis is "up" at the port but
// never answers, and no released port can be claimed by another process.
async function destroyingListener() {
  const server = net.createServer((socket) => socket.destroy());
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return server;
}

// A bullmq cmd node awaits its command, so a command queued for ever would lose the message:
// a Redis producer must reject while Redis is down (maxRetriesPerRequest, skipWaitingForReady).
// A bullmq run node on the same dead port shows one status, red "disconnected".
liveTest(
  REDIS_ADAPTER,
  "a bullmq cmd command is rejected, not queued, and bullmq run shows disconnected, while Redis is unreachable",
  {},
  async ({ nr }) => {
    const $ = scope("down");
    const server = await destroyingListener();
    try {
      const start = nr.mark();
      await nr.deploy(
        flow(
          {
            id: $("queue"),
            type: "bullmq-queue-server",
            name: "down",
            deployment: "single",
            address: "127.0.0.1",
            port: String(server.address().port),
          },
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
      await assert.rejects(
        request(nr, $, "cmd", { cmd: "add", payload: "lost?" }, 3000),
        /Reached the max retries per request limit/,
      );
      await nr.waitFor(
        "status",
        (status, rec) => rec.id === $("run") && status.fill === "red",
      );
      const settled = await logFence(nr, $("fence"));
      const red = nr
        .history(start, settled)
        .filter(
          (r) =>
            r.kind === "status" && r.id === $("run") && r.data.fill === "red",
        )
        .map((r) => ({
          fill: r.data.fill,
          shape: r.data.shape,
          text: r.data.text,
        }));
      assert.ok(red.length > 0);
      for (const status of red) {
        assert.deepEqual(status, {
          fill: "red",
          shape: "ring",
          text: "disconnected",
        });
      }
    } finally {
      server.close();
      await once(server, "close");
    }
  },
);

// A stand-in at a free port: it accepts and destroys every socket ("refused" is emitted for each
// one, so a test can wait on it) until open(port) is called. From then on it is a transparent
// proxy to the Redis at `port`.
async function refusingProxy() {
  const server = net.createServer((socket) => {
    if (!server.target) {
      socket.destroy();
      server.emit("refused");
      return;
    }
    server.sockets.push(socket);
    const upstream = net.connect(server.target, "127.0.0.1");
    socket.pipe(upstream);
    upstream.pipe(socket);
    upstream.on("close", () => socket.destroy());
    upstream.on("error", () => socket.destroy());
    socket.on("close", () => upstream.destroy());
    socket.on("error", () => upstream.destroy());
  });
  server.sockets = [];
  server.open = (port) => {
    server.target = port;
  };
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return server;
}

// A bullmq cmd node deployed while Redis is down. The stand-in at a free port accepts and
// destroys every socket until the test makes it a proxy to the running Redis. Redis is exposed
// after the first destroyed socket, before the startup INFO has failed, and a fresh add on the SAME
// deployment must succeed. If Redis returns only after the producer's maxRetriesPerRequest: 1 has
// rejected BullMQ's startup INFO, BullMQ keeps that rejection until the next deploy. That is the
// 2.0.0 behavior, kept by an owner decision and documented in docs/TROUBLESHOOTING.md.
liveTest(
  REDIS_ADAPTER,
  "a bullmq cmd node deployed while Redis is down serves an add when Redis is exposed before the startup INFO has failed",
  { timeout: 60000 },
  async ({ nr, store }) => {
    const $ = scope("late-before");
    const server = await refusingProxy();
    try {
      const refused = once(server, "refused");
      // Exposed inside the first refusal, before the deploy is even acknowledged, so a slow
      // acknowledgement cannot use up the startup INFO's retries.
      server.once("refused", () => server.open(store.port));
      await nr.deploy(
        flow(
          {
            id: $("queue"),
            type: "bullmq-queue-server",
            name: $("name"),
            deployment: "single",
            address: "127.0.0.1",
            port: String(server.address().port),
          },
          through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
        ),
      );
      await refused;
      const added = await request(
        nr,
        $,
        "cmd",
        { cmd: "add", payload: "after the startup outage" },
        20000,
      );
      assert.equal(added.payload.name, "default");
    } finally {
      server.sockets.forEach((socket) => socket.destroy());
      server.close();
      await once(server, "close");
    }
  },
);

// BullMQ emits "drained" with one argument, the stream id. It must arrive as msg.bull.eventId
// like every other event, with no payload.
liveTest(
  REDIS_ADAPTER,
  "the drained event carries its event id in msg.bull.eventId",
  {},
  async ({ store, nr }) => {
    const $ = scope("drained");
    await nr.deploy(
      flow(
        queueNode(REDIS_ADAPTER, store, $("queue"), "drainedcasts"),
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
          events: "waiting,drained",
          wires: [[$("events-out")]],
        },
        debug($("events-out")),
      ),
    );
    // A delayed probe job would keep BullMQ from emitting drained.
    await proveEventsLive($, nr, {}, "waiting", {
      observer: await REDIS_ADAPTER.eventsObserver(store),
      queue: "drainedcasts",
    });
    const after = nr.mark();
    const [drained] = await Promise.all([
      nr.waitFor(
        "debug",
        (d) => d.id === $("events-out") && d.msg.topic === "drained",
        { after },
      ),
      request(nr, $, "cmd", { cmd: "add", payload: "drain me" }),
    ]);
    const { bull, payload } = drained.data.msg;
    assert.equal(typeof bull.eventId, "string");
    assert.match(bull.eventId, /^\d+-\d+$/);
    assert.deepEqual(payload, UNDEFINED);
  },
);

// Guard for any future command timeout: a worker's blocking connection
// and the events reader (a duplicate that inherits every connection option) block on the
// server for about 10 s. A delayed job runs and completes 12 s after it is added: the worker was
// idle and the events reader was waiting for that whole time, and both still work.
liveTest(
  REDIS_ADAPTER,
  "a worker and an events reader idle for longer than 10 seconds still work",
  { timeout: 60000 },
  async ({ store, nr }) => {
    const $ = scope("idle");
    await nr.deploy(
      flow(
        queueNode(REDIS_ADAPTER, store, $("queue"), "idlecasts"),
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
          events: "delayed,completed",
          wires: [[$("events-out")]],
        },
        debug($("events-out")),
        fence($("fence")),
      ),
    );
    await proveEventsLive($, nr, { delay: 600000 }, "delayed", {
      observer: await REDIS_ADAPTER.eventsObserver(store),
      queue: "idlecasts",
    });
    const before = nr.mark();
    const added = Date.now();
    const [ran, completed] = await Promise.all([
      nr.waitFor("debug", (d) => d.id === $("run-out"), {
        ms: 25000,
        after: before,
      }),
      nr.waitFor(
        "debug",
        (d) =>
          d.id === $("events-out") &&
          d.msg.topic === "completed" &&
          String(d.msg.payload.jobId) === "idle-job",
        { ms: 25000, after: before },
      ),
      request(nr, $, "cmd", {
        cmd: "add",
        payload: "after the idle time",
        jobopts: { jobId: "idle-job", delay: 12000 },
      }),
    ]);
    assert.ok(Date.now() - added >= 11000, "the job waited past 10 s");
    assert.equal(ran.data.msg.payload, "after the idle time");
    assert.equal(completed.data.msg.payload.jobId, "idle-job");
    // BullMQ may report a command timeout, retry and still deliver: neither consumer may have
    // logged an error or shown a red status since the job was added.
    const fenced = await logFence(nr, $("fence"));
    assert.deepEqual(
      nr
        .history(before, fenced)
        .filter(
          (rec) =>
            (rec.kind === "log" && /\[error\]/.test(rec.data)) ||
            (rec.kind === "status" &&
              [$("run"), $("events")].includes(rec.id) &&
              rec.data.fill === "red"),
        )
        .map((rec) => rec.data),
      [],
      "no consumer error or red status while idle",
    );
  },
);

// A Date reaches bullmq cmd only from a flow (an HTTP body or a store reply is JSON). A Function
// node with the vm module builds it in a new VM context, so it is not an instance of this
// process's Date (the Function node's own Date is the host Date). The
// same node makes the values JSON cannot carry: NaN, Infinity and an Invalid Date.
for (const adapter of ADAPTERS) {
  liveTest(
    adapter,
    "getDelayedCount takes the msg.timestamp bound as a Date made in a Function node",
    {},
    async ({ store, nr }) => {
      const $ = scope("date-bound");
      const queueName = "date-bound";
      await withProducer(adapter, store, queueName, async (producer) => {
        await nr.deploy(
          flow(
            queueNode(adapter, store, $("queue"), queueName),
            through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
            httpIn($("dated-in"), [$("to-date")]),
            {
              id: $("to-date"),
              type: "function",
              func: [
                'if (msg.make === "date") { msg.timestamp = vm.runInNewContext("new Date(" + msg.timestamp + ")"); }',
                'if (msg.make === "nan") { msg.timestamp = NaN; }',
                'if (msg.make === "infinity") { msg.timestamp = Infinity; }',
                'if (msg.make === "invalid") { msg.timestamp = new Date(NaN); }',
                "return msg;",
              ].join("\n"),
              libs: [{ var: "vm", module: "vm" }],
              outputs: 1,
              wires: [[$("dated")]],
            },
            {
              id: $("dated"),
              type: "bullmq cmd",
              queue: $("queue"),
              wires: [[$("dated-out")]],
            },
            debug($("dated-out")),
            catchNode($("dated-catch"), [$("dated")], [$("dated-err")]),
            debug($("dated-err")),
          ),
        );
        await request(nr, $, "cmd", {
          cmd: "add",
          payload: "later",
          jobopts: { jobId: "dated-1", delay: 600000 },
        });
        const { timestamp, opts } = await producer.getJob("dated-1");
        const due = timestamp + opts.delay;
        const count = async (make, bound) =>
          (
            await request(nr, $, "dated", {
              cmd: "getDelayedCount",
              make,
              timestamp: bound,
            })
          ).payload;
        // The Date is accepted although it comes from another context. The bound is
        // exclusive: the job counts only when the Date is after its due time.
        assert.equal(await count("date", due), 0);
        assert.equal(await count("date", due + 1), 1);
        for (const make of ["nan", "infinity", "invalid"]) {
          await assert.rejects(
            count(make),
            /msg\.timestamp must be a whole number of epoch milliseconds/,
            make,
          );
        }
      });
    },
  );
}

// A manual job nobody settles fails its attempt once Ack Timeout elapses. The setting is parsed
// from a number (1000) or a string ("1500"), and the failure reason names the configured
// milliseconds, so a parse that falls back to the 5-minute default or reads "1000" as 1 fails.
for (const adapter of ADAPTERS) {
  liveTest(
    adapter,
    "manual acknowledgement fails the attempt when the Ack Timeout elapses",
    {},
    async ({ store, nr }) => {
      for (const [index, setting] of [1000, "1500"].entries()) {
        const $ = scope(`ack-timeout-${index}`);
        const queueName = `ack-timeout-${index}`;
        const jobId = `never-settled-${index}`;
        await withProducer(adapter, store, queueName, async (inspector) => {
          await nr.deploy(ackFlow(adapter, store, $, queueName, setting));
          await proveEventsLive($, nr, { delay: 600000 }, "delayed", {
            observer: await adapter.eventsObserver(store),
            queue: queueName,
          });
          const ack = ackHelpers(nr, $, inspector);
          const failed = ack.finished(jobId, "failed");
          await ack.activate(jobId);
          const { data } = await failed;
          assert.ok(
            data.msg.payload.failedReason.includes(
              `timed out after ${Number(setting)}ms`,
            ),
            data.msg.payload.failedReason,
          );
          assert.equal(await ack.state(jobId), "failed");
        });
      }
    },
  );
}

for (const adapter of ADAPTERS) {
  liveTest(
    adapter,
    "flow adds, runs, and manages BullMQ v6 schedulers",
    {},
    async ({ store, nr }) => {
      const $ = scope("base");
      await nr.deploy(
        flow(
          queueNode(adapter, store, $("queue"), "standalonecasts"),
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
        ),
      );

      // Armed before the add: the worker output has 10 s from the add, as before.
      const [ran, added] = await Promise.all([
        nextFrom(nr, $("run-out"), undefined, 10000),
        request(nr, $, "cmd", {
          cmd: "add",
          payload: "hello standalone redis",
          jobopts: { removeOnComplete: true },
        }),
      ]);
      assert.equal(added.payload.name, "default");
      assert.equal(ran.data.msg.payload, "hello standalone redis");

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

      const count = await request(nr, $, "cmd", {
        cmd: "getJobSchedulersCount",
      });
      assert.equal(count.payload, 1);

      const fetched = await request(nr, $, "cmd", {
        cmd: "getJobScheduler",
        schedulerId: "gateway-FCC23DFFFE0AA2A8",
      });
      assert.equal(fetched.payload.key, "gateway-FCC23DFFFE0AA2A8");

      const removed = await request(nr, $, "cmd", {
        cmd: "removeJobScheduler",
        schedulerId: "gateway-FCC23DFFFE0AA2A8",
      });
      assert.equal(removed.payload, true);
    },
  );

  liveTest(
    adapter,
    "dedicated Job Scheduler example commands work against the backend",
    {},
    async ({ store, nr }) => {
      const $ = scope("repeat");
      const example = readExampleFlow("examples/repeatable_jobs.json");
      const exampleQueue = example.find(
        (node) => node.id === "queue-repeatable-jobs",
      );
      await nr.deploy(
        flow(
          {
            // The shipped example is Redis-shaped. Keep its queue name and job
            // options -- that is what makes this a test of the example rather
            // than of a hand-written flow -- but let the adapter own the
            // connection, so the example's own Job Scheduler commands are
            // exercised against whichever backend is under test.
            ...exampleQueue,
            ...queueNode(adapter, store, $("queue"), exampleQueue.name),
          },
          through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
        ),
      );
      const exampleCommand = (nodeId, msg = {}) =>
        request(nr, $, "cmd", messageFromExampleFunction(example, nodeId, msg));

      const schedulerId = "gateway-FCC23DFFFE0AA2A8";
      const addResult = await exampleCommand("fn-repeat-add", {
        payload: schedulerId,
      });
      assert.equal(addResult.payload.name, "default");
      assert.equal(addResult.payload.data.payload, schedulerId);

      const listResult = await exampleCommand("fn-repeat-get-all");
      assert.deepEqual(
        listResult.payload.map((scheduler) => scheduler.key),
        [schedulerId],
      );

      const countResult = await exampleCommand("fn-repeat-count");
      assert.equal(countResult.payload, 1);

      const getResult = await exampleCommand("fn-repeat-get-by-key", {
        payload: schedulerId,
      });
      assert.equal(getResult.payload.key, schedulerId);
      assert.equal(getResult.payload.pattern, "30 9,19,29,39,49,59 * * * *");

      const removeResult = await exampleCommand("fn-repeat-remove-by-key", {
        payload: schedulerId,
      });
      assert.equal(removeResult.payload, true);

      const emptyCount = await exampleCommand("fn-repeat-count");
      assert.equal(emptyCount.payload, 0);

      await exampleCommand("fn-repeat-add", { payload: schedulerId });
      const stopResult = await exampleCommand("fn-repeat-stop-all");
      assert.deepEqual(stopResult.payload.removedSchedulers, [schedulerId]);
      const finalCount = await exampleCommand("fn-repeat-count");
      assert.equal(finalCount.payload, 0);
    },
  );

  liveTest(
    adapter,
    "bullmq cmd manages delayed jobs, priorities, and global rate limits",
    {},
    async ({ store, nr }) => {
      const $ = scope("feature");
      await nr.deploy(
        flow(
          queueNode(adapter, store, $("queue"), "featurecasts"),
          through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
        ),
      );
      const cmd = (fields) => request(nr, $, "cmd", fields);

      const delayed = await cmd({
        cmd: "add",
        payload: "delayed payload",
        jobopts: { jobId: "delayed-1", delay: 60000 },
      });
      assert.equal(delayed.payload.id, "delayed-1");

      const delayedJobs = await cmd({ cmd: "getDelayed" });
      assert.deepEqual(
        delayedJobs.payload.map((job) => job.id),
        ["delayed-1"],
      );

      const promoted = await cmd({ cmd: "promoteJob", jobId: "delayed-1" });
      assert.equal(promoted.payload.id, "delayed-1");

      await cmd({
        cmd: "add",
        payload: "low priority",
        jobopts: { jobId: "priority-low", priority: 10 },
      });
      await cmd({
        cmd: "add",
        payload: "high priority",
        jobopts: { jobId: "priority-high", priority: 1 },
      });

      const prioritized = await cmd({ cmd: "getPrioritized" });
      assert.deepEqual(prioritized.payload.map((job) => job.id).sort(), [
        "priority-high",
        "priority-low",
      ]);

      const priorityCounts = await cmd({
        cmd: "getCountsPerPriority",
        priorities: [1, 10],
      });
      assert.deepEqual(priorityCounts.payload, { 1: 1, 10: 1 });

      assert.equal(
        (await cmd({ cmd: "setGlobalRateLimit", max: 2, duration: 1000 }))
          .payload,
        true,
      );
      assert.deepEqual((await cmd({ cmd: "getGlobalRateLimit" })).payload, {
        max: 2,
        duration: 1000,
      });
      assert.equal((await cmd({ cmd: "removeGlobalRateLimit" })).payload, 2);
    },
  );

  liveTest(
    adapter,
    "bullmq events reports deduplicated jobs from bullmq cmd",
    {},
    async ({ store, nr }) => {
      const $ = scope("events");
      await nr.deploy(
        flow(
          queueNode(adapter, store, $("queue"), "eventcasts"),
          through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
          {
            id: $("events"),
            type: "bullmq events",
            queue: $("queue"),
            // "waiting" exists only for the subscription probe below.
            events: "waiting,deduplicated",
            wires: [[$("events-out")]],
          },
          debug($("events-out")),
        ),
      );
      // The deduplicated event this test asserts on is lost if it is written before the
      // blocking stream read is live. Prove that first (see proveEventsLive).
      await proveEventsLive($, nr, {}, "waiting", {
        observer: await adapter.eventsObserver(store),
        queue: "eventcasts",
      });
      const cmd = (fields) => request(nr, $, "cmd", fields);

      await cmd({
        cmd: "add",
        payload: "first dedupe",
        jobopts: {
          jobId: "dedupe-source",
          deduplication: { id: "dedupe-key" },
        },
      });
      // Only an event after the duplicate add counts, and it must name the duplicate.
      const beforeDuplicate = nr.mark();
      await cmd({
        cmd: "add",
        payload: "second dedupe",
        jobopts: {
          jobId: "dedupe-duplicate",
          deduplication: { id: "dedupe-key" },
        },
      });

      const retainedJobId = await cmd({
        cmd: "getDeduplicationJobId",
        deduplicationId: "dedupe-key",
      });
      assert.equal(retainedJobId.payload, "dedupe-source");

      const event = await nr.waitFor(
        "debug",
        (d) => d.id === $("events-out") && d.msg.topic === "deduplicated",
        { after: beforeDuplicate },
      );
      assert.equal(event.data.msg.bull.queue, "eventcasts");
      assert.equal(event.data.msg.payload.deduplicationId, "dedupe-key");
      assert.equal(
        event.data.msg.payload.deduplicatedJobId,
        "dedupe-duplicate",
      );

      const removed = await cmd({
        cmd: "removeDeduplicationKey",
        deduplicationId: "dedupe-key",
      });
      assert.equal(removed.payload, 1);
    },
  );

  // BullMQ 6.6.0 added deduplication.reschedule: a duplicate add moves the run time of the
  // existing delayed job and keeps its id and data.
  liveTest(
    adapter,
    "deduplication reschedule moves the delayed job, a plain duplicate leaves it and replace wins",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("dedupe-reschedule");
      const queueName = "dedupe-reschedule";
      await withProducer(adapter, store, queueName, async (producer) => {
        await nr.deploy(
          flow(
            queueNode(adapter, store, $("queue"), queueName),
            through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
          ),
        );
        const cmd = (fields) => request(nr, $, "cmd", fields);
        const FIRST_DELAY = 600000;
        const SECOND_DELAY = 1200000;
        const add = (id, payload, deduplication, delay) =>
          cmd({
            cmd: "add",
            payload,
            jobopts: { jobId: id, delay, deduplication },
          });
        // A cutoff between the two due times: getDelayedCount(cutoff) counts the delayed jobs due
        // strictly before it, so it reads the real eligibility time (the delayed-set score on
        // Redis), not only the delay saved on the job.
        const cutoff = Date.now() + (FIRST_DELAY + SECOND_DELAY) / 2;
        // The delayed jobs must be exactly `ids`; returns the one named `jobId`.
        const stored = async (jobId, ids = [jobId]) => {
          const jobs = await delayedJobs(producer);
          assert.deepEqual(jobs.map((job) => job.id).sort(), ids.sort());
          return jobs.find((job) => job.id === jobId);
        };

        // Control: a second add without reschedule leaves the first job as it was.
        await add("ctrl-first", "first", { id: "ctrl-key" }, FIRST_DELAY);
        const before = await stored("ctrl-first");
        assert.equal(before.delay, FIRST_DELAY);
        await add("ctrl-second", "second", { id: "ctrl-key" }, SECOND_DELAY);
        assert.deepEqual(await stored("ctrl-first"), before);
        assert.equal(await producer.getDelayedCount(cutoff), 1);
        assert.equal(
          (
            await cmd({
              cmd: "getDeduplicationJobId",
              deduplicationId: "ctrl-key",
            })
          ).payload,
          "ctrl-first",
        );
        await cmd({
          cmd: "removeDeduplicationKey",
          deduplicationId: "ctrl-key",
        });

        // reschedule: one job, the first id and data, the run time of the second add.
        await add("resched-first", "first", { id: "resched-key" }, FIRST_DELAY);
        const both = ["ctrl-first", "resched-first"];
        const first = await stored("resched-first", both);
        assert.equal(first.delay, FIRST_DELAY);
        assert.equal(await producer.getDelayedCount(cutoff), 2);
        await add(
          "resched-second",
          "second",
          { id: "resched-key", reschedule: true },
          SECOND_DELAY,
        );
        const after = await stored("resched-first", both);
        assert.deepEqual(after.data, { payload: "first" });
        assert.equal(after.name, first.name);
        assert.equal(after.delay, SECOND_DELAY);
        // Only the control job is still due before the cutoff.
        assert.equal(await producer.getDelayedCount(cutoff), 1);
        assert.equal(
          await producer.getJobCountByTypes("delayed", "waiting"),
          2,
        );
        assert.equal(
          (
            await cmd({
              cmd: "getDeduplicationJobId",
              deduplicationId: "resched-key",
            })
          ).payload,
          "resched-first",
        );

        // replace: true wins over reschedule: the second job replaces the first.
        await add("rep-first", "first", { id: "rep-key" }, FIRST_DELAY);
        await add(
          "rep-second",
          "second",
          { id: "rep-key", reschedule: true, replace: true },
          SECOND_DELAY,
        );
        const replaced = await stored("rep-second", [
          "ctrl-first",
          "resched-first",
          "rep-second",
        ]);
        assert.deepEqual(replaced.data, { payload: "second" });
        assert.equal(replaced.delay, SECOND_DELAY);
        assert.equal(await producer.getDelayedCount(cutoff), 1);
      });
    },
  );

  liveTest(
    adapter,
    "bullmq flow adds parent and child jobs through FlowProducer",
    {},
    async ({ store, nr }) => {
      const $ = scope("flowproducer");
      await nr.deploy(
        flow(
          queueNode(adapter, store, $("queue"), "flowcasts", {
            removeOnComplete: "100",
            removeOnFail: "500",
          }),
          through($, "flow", { type: "bullmq flow", queue: $("queue") }),
        ),
      );

      const { payload } = await request(nr, $, "flow", {
        payload: {
          name: "parent",
          queueName: "flowcasts",
          data: { payload: "parent payload" },
          children: [
            {
              name: "child",
              queueName: "flowcasts",
              data: { payload: "child payload" },
              opts: { removeOnFail: false },
            },
            {
              // A queue that flowopts.queuesOptions does not name: only the config node's
              // retention applies.
              name: "child-b",
              queueName: "flowcasts-b",
              data: { payload: "second queue" },
            },
          ],
        },
        flowopts: {
          queuesOptions: {
            flowcasts: {
              defaultJobOptions: { removeOnComplete: 25 },
            },
          },
        },
      });
      assert.equal(payload.job.name, "parent");
      assert.equal(payload.job.queueName, "flowcasts");
      assert.equal(payload.job.opts.removeOnComplete, 25);
      assert.equal(payload.job.opts.removeOnFail, 500);
      assert.equal(payload.children[0].job.name, "child");
      assert.equal(payload.children[0].job.queueName, "flowcasts");
      assert.equal(payload.children[0].job.opts.removeOnComplete, 25);
      assert.equal(payload.children[0].job.opts.removeOnFail, false);
      assert.equal(payload.children[1].job.name, "child-b");
      assert.equal(payload.children[1].job.queueName, "flowcasts-b");
      assert.equal(payload.children[1].job.opts.removeOnComplete, 100);
      assert.equal(payload.children[1].job.opts.removeOnFail, 500);
    },
  );

  liveTest(
    adapter,
    "bullmq job cancelJob aborts each live retry attempt",
    {},
    async ({ store, nr }) => {
      const $ = scope("cancel");
      await nr.deploy(
        flow(
          queueNode(adapter, store, $("queue"), "cancelcasts"),
          through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
          {
            id: $("events"),
            type: "bullmq events",
            queue: $("queue"),
            // "delayed" exists only for the subscription probe below.
            events: "delayed,failed",
            wires: [[$("events-out")]],
          },
          debug($("events-out")),
          {
            id: $("run"),
            type: "bullmq run",
            queue: $("queue"),
            completionMode: "manual",
            ackTimeout: 300000,
            concurrency: 1,
            wires: [[$("cancel")]],
          },
          {
            id: $("cancel"),
            type: "bullmq job",
            action: "cancelJob",
            wires: [[$("job-out")]],
          },
          debug($("job-out")),
        ),
      );
      // Delayed probes: the worker above never picks them up.
      await proveEventsLive($, nr, { delay: 600000 }, "delayed", {
        observer: await adapter.eventsObserver(store),
        queue: "cancelcasts",
      });

      // Both waits start before the add and share one 10 s deadline, as before the migration.
      const start = nr.mark();
      const [cancelOutputs, failed] = await Promise.all([
        collect(nr, $("job-out"), 2, { after: start }),
        nr.waitFor(
          "debug",
          (d) =>
            d.id === $("events-out") &&
            d.msg.topic === "failed" &&
            d.msg.payload.jobId === "cancel-me",
          { after: start, ms: 10000 },
        ),
        request(nr, $, "cmd", {
          cmd: "add",
          payload: "cancel me",
          jobopts: { jobId: "cancel-me", attempts: 2, removeOnFail: false },
        }),
      ]);

      // Proves the arity-3 processor really did make BullMQ create and track an
      // AbortController for this job: cancelJob returns false when no
      // cancellable processor is registered.
      assert.deepEqual(
        cancelOutputs.map((rec) => rec.data.msg.payload),
        [true, true],
      );

      // Only ONE failed event, even though both attempts are cancelled: BullMQ
      // emits "failed" from moveToFinished, which a retryable failure never
      // reaches -- Job.moveToFailed branches to moveToDelayed/retryJob while
      // attempts remain (see node_modules/bullmq/dist/cjs/classes/job.js,
      // "Only record failed metrics when job is not retrying").
      // Aborting the signal does not settle the acknowledgement on its own, so
      // this event only arrives if the abort listener failed the job.
      assert.match(
        failed.data.msg.payload.failedReason,
        /BullMQ job cancelled/,
      );
    },
  );

  liveTest(
    adapter,
    "bullmq job cancelAllJobs aborts every active job on its worker",
    {},
    async ({ store, nr }) => {
      const $ = scope("cancelall");
      const inspector = adapter.inspectorQueue("cancelallcasts", store);
      inspector.on("error", () => {});
      try {
        await nr.deploy(
          flow(
            queueNode(adapter, store, $("queue"), "cancelallcasts"),
            through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
            {
              id: $("run"),
              type: "bullmq run",
              queue: $("queue"),
              completionMode: "manual",
              ackTimeout: 300000,
              concurrency: 2,
              wires: [[$("active")]],
            },
            debug($("active")),
            through($, "cancel-all", {
              type: "bullmq job",
              action: "cancelAllJobs",
            }),
          ),
        );

        await request(nr, $, "cmd", {
          cmd: "addBulk",
          payload: [
            { name: "first", data: { payload: "first" } },
            { name: "second", data: { payload: "second" } },
          ],
        });
        const [first] = await collect(nr, $("active"), 2);
        const cancelled = await request(nr, $, "cancel-all", first.data.msg);
        assert.equal(cancelled.payload, true);

        // No events node: adding one would change what is under test, and polling the
        // store is not allowed. Closing the run node waits for both jobs to settle, so the
        // store then holds their final state. The failure reason tells a cancelled job
        // from one that the close itself failed ("closed before acknowledgement").
        await nr.deploy(flow());
        assert.equal(await inspector.getFailedCount(), 2);
        const failed = await inspector.getFailed();
        assert.deepEqual(
          failed.map((job) => job.failedReason),
          ["BullMQ job cancelled", "BullMQ job cancelled"],
        );
      } finally {
        await inspector.close();
      }
    },
  );

  liveTest(
    adapter,
    "closing Node-RED with an active manual job finalizes it as failed",
    { timeout: 30000 },
    async ({ store, nr }) => {
      const $ = scope("shutdown");
      const queueName = "shutdowncasts";
      const inspector = adapter.inspectorQueue(queueName, store);
      inspector.on("error", () => {});
      try {
        await nr.deploy(
          flow(
            queueNode(adapter, store, $("queue"), queueName),
            through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
            {
              id: $("run"),
              type: "bullmq run",
              queue: $("queue"),
              completionMode: "manual",
              ackTimeout: 300000,
              concurrency: 1,
              wires: [[$("active")]],
            },
            debug($("active")),
          ),
        );
        await inspector.waitUntilReady();

        const added = await request(nr, $, "cmd", {
          cmd: "add",
          payload: "still active",
          jobopts: { removeOnFail: false },
        });
        const jobId = added.payload.id;
        await nextFrom(nr, $("active"));

        // A redeploy without the nodes closes them exactly as shutting Node-RED down does,
        // and waits for the close: the shared Node-RED child must stay up for other tests.
        await nr.deploy(flow());

        const job = await inspector.getJob(jobId);
        assert.equal(await job.getState(), "failed");
        assert.match(
          job.failedReason,
          /BullMQ run node closed before acknowledgement/,
        );
      } finally {
        await inspector.close();
      }
    },
  );

  liveTest(
    adapter,
    "bullmq job resumes a delayed job at the step recorded by updateData",
    {},
    async ({ store, nr }) => {
      const $ = scope("steps");
      await nr.deploy(
        flow(
          queueNode(adapter, store, $("queue"), "stepcasts"),
          through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
          {
            id: $("run"),
            type: "bullmq run",
            name: "step worker",
            queue: $("queue"),
            completionMode: "manual",
            ackTimeout: 300000,
            concurrency: 1,
            wires: [[$("activations")]],
          },
          debug($("activations")),
          through($, "job", { type: "bullmq job", action: "complete" }),
        ),
      );

      await request(nr, $, "cmd", {
        cmd: "add",
        jobData: { step: "first" },
        jobopts: { attempts: 1, removeOnComplete: false },
      });
      const first = await nextFrom(nr, $("activations"));
      assert.equal(first.data.msg.job.data.step, "first");

      // Record the next step, then delay the job instead of failing it.
      const updated = await request(nr, $, "job", {
        ...first.data.msg,
        cmd: "updateData",
        jobData: { step: "second" },
      });
      assert.equal(updated.payload.data.step, "second");
      await request(nr, $, "job", {
        ...first.data.msg,
        cmd: "moveToDelayed",
        delay: 50,
      });

      const second = await nextFrom(nr, $("activations"), first);
      // Only reachable if the lock token really moved the job to delayed
      // rather than failing it, and updateData survived the transition.
      assert.equal(second.data.msg.job.data.step, "second");
      assert.equal(
        second.data.msg.job.attemptsMade,
        0,
        "a step transition must not count as a retry",
      );

      const completed = await request(nr, $, "job", {
        ...second.data.msg,
        cmd: "complete",
        payload: "done",
      });
      assert.equal(completed.payload, "done");
    },
  );

  // The acknowledgement of a manual job, observed in the store: each action either settles it
  // (a further action fails with "Missing, stale") or leaves it open (complete still works).
  liveTest(
    adapter,
    "bullmq job step actions settle or keep open the acknowledgement",
    { timeout: 90000 },
    async ({ store, nr }) => {
      const $ = scope("ackstep");
      const queueName = "ackstepcasts";
      const inspector = adapter.inspectorQueue(queueName, store);
      inspector.on("error", () => {});
      try {
        await nr.deploy(ackFlow(adapter, store, $, queueName));
        await proveEventsLive($, nr, { delay: 600000 }, "delayed", {
          observer: await adapter.eventsObserver(store),
          queue: queueName,
        });
        const ack = ackHelpers(nr, $, inspector);

        // updateData persists the step and leaves the acknowledgement open.
        let active = await ack.activate("upd", { step: "first" });
        await ack.act(active, "updateData", { jobData: { step: "second" } });
        assert.deepEqual((await inspector.getJob("upd")).data, {
          step: "second",
        });
        assert.equal(await ack.state("upd"), "active");
        await ack.complete(active, "upd");

        // moveToDelayed without a delay fails and leaves the acknowledgement open.
        active = await ack.activate("nodelay");
        await assert.rejects(ack.act(active, "moveToDelayed"), /msg\.delay/);
        assert.equal(await ack.state("nodelay"), "active");
        await ack.complete(active, "nodelay");

        // moveToWaitingChildren is not offered; the acknowledgement stays open.
        active = await ack.activate("children");
        await assert.rejects(
          ack.act(active, "moveToWaitingChildren"),
          /Unsupported bullmq job action/,
        );
        assert.equal(await ack.state("children"), "active");
        await ack.complete(active, "children");

        // moveToDelayed moves the job to delayed and settles the acknowledgement.
        active = await ack.activate("later");
        let start = nr.mark();
        let reply = await ack.act(active, "moveToDelayed", { delay: 600000 });
        assert.equal(reply.payload, true);
        const later = await inspector.getJob("later");
        assert.equal(await later.getState(), "delayed");
        // The stored delay is the one asked for, less the time the request took.
        assert.ok(
          later.delay > 590000 && later.delay <= 600000,
          `stored delay ${later.delay}`,
        );
        // The worker took another job, so it has finished with this one.
        await ack.complete(await ack.activate("flush"), "flush");
        await ack.assertRunHealthy(start);
        await ack.assertSettled(active);
        await later.remove();

        // moveToWait returns the job to the queue (paused, so no worker takes it back at
        // once) and settles the acknowledgement; resumed, the job gets a new one.
        active = await ack.activate("again");
        await inspector.pause();
        start = nr.mark();
        reply = await ack.act(active, "moveToWait");
        assert.equal(reply.payload, true);
        assert.equal(await ack.state("again"), "waiting");
        const [resumed] = await Promise.all([
          ack.nextActivation("again"),
          inspector.resume(),
        ]);
        assert.notEqual(resumed.bull.ackId, active.bull.ackId);
        await ack.assertRunHealthy(start);
        await ack.assertSettled(active);
        await ack.complete(resumed, "again");
      } finally {
        await inspector.close();
      }
    },
  );

  liveTest(
    adapter,
    "bullmq job cancelJob fails the job once and a settled acknowledgement cannot be cancelled",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("ackcancel");
      const queueName = "ackcancelcasts";
      const inspector = adapter.inspectorQueue(queueName, store);
      inspector.on("error", () => {});
      try {
        await nr.deploy(ackFlow(adapter, store, $, queueName));
        await proveEventsLive($, nr, { delay: 600000 }, "delayed", {
          observer: await adapter.eventsObserver(store),
          queue: queueName,
        });
        const ack = ackHelpers(nr, $, inspector);

        // The reason of msg.reason reaches the store, and a complete racing in afterwards
        // finds no acknowledgement and does not change the job.
        let active = await ack.activate("cancelled");
        const [, reply] = await Promise.all([
          ack.finished("cancelled", "failed"),
          ack.act(active, "cancelJob", { reason: "operator abort" }),
        ]);
        assert.equal(reply.payload, true);
        const failed = await inspector.getJob("cancelled");
        assert.equal(await failed.getState(), "failed");
        assert.equal(failed.failedReason, "operator abort");
        await ack.assertSettled(active);
        assert.equal(await ack.state("cancelled"), "failed");

        // A completed job's acknowledgement cannot be cancelled afterwards.
        active = await ack.activate("done");
        await ack.complete(active, "done");
        await assert.rejects(ack.act(active, "cancelJob"), /Missing, stale/);
        assert.equal(await ack.state("done"), "completed");
      } finally {
        await inspector.close();
      }
    },
  );

  liveTest(
    adapter,
    "bullmq flow addBulk creates trees across separate queues atomically",
    {},
    async ({ store, nr }) => {
      const $ = scope("bulk");
      await nr.deploy(
        flow(
          // Queue-level retention must reach bulk jobs too: addBulk takes no options argument.
          queueNode(adapter, store, $("queue"), "bulkcasts", {
            removeOnFail: "7",
          }),
          through($, "flow", { type: "bullmq flow", queue: $("queue") }),
        ),
      );

      // No tree is not a bulk add.
      await assert.rejects(
        request(nr, $, "flow", { payload: [] }),
        /at least one flow tree/,
      );

      // Atomic: the second tree is rejected by BullMQ before anything is written, so the valid
      // first tree must not exist either. One add() per tree would have created it.
      await assert.rejects(
        request(nr, $, "flow", {
          payload: [
            { name: "valid", queueName: "bulk-abort", data: {} },
            {
              name: "invalid",
              queueName: "bulk-abort-b",
              data: {},
              opts: { deduplication: { id: "d1" } },
              children: [{ name: "c", queueName: "bulk-abort-c", data: {} }],
            },
          ],
        }),
        /Deduplication options cannot be used/,
      );
      const aborted = adapter.inspectorQueue("bulk-abort", store);
      try {
        aborted.on("error", () => {});
        assert.equal(await aborted.getWaitingCount(), 0);
      } finally {
        await aborted.close();
      }

      const added = await request(nr, $, "flow", {
        payload: [
          { name: "one", queueName: "bulk-a", data: { n: 1 } },
          {
            name: "two",
            queueName: "bulk-b",
            data: { n: 2 },
            opts: { removeOnFail: 99 },
            children: [{ name: "two-child", queueName: "bulk-c", data: {} }],
          },
        ],
      });
      assert.equal(added.payload.length, 2);
      // Retention applied where absent, the caller's own opts left alone, children too.
      assert.equal(added.payload[0].job.opts.removeOnFail, 7);
      assert.equal(added.payload[1].job.queueName, "bulk-b");
      assert.equal(added.payload[1].job.opts.removeOnFail, 99);
      assert.equal(added.payload[1].children[0].job.queueName, "bulk-c");
      assert.equal(added.payload[1].children[0].job.opts.removeOnFail, 7);

      // Both queues really got their job, which is what addBulk buys over
      // two separate add() calls. Counted through BullMQ's own API rather
      // than raw Redis keys, so it means the same on either backend.
      const inspectors = ["bulk-a", "bulk-b", "bulk-c"].map((bulkQueue) =>
        adapter.inspectorQueue(bulkQueue, store),
      );
      try {
        for (const inspector of inspectors) {
          inspector.on("error", () => {});
        }
        // bulk-b holds the parent of a tree: it waits for its child on bulk-c.
        assert.equal(await inspectors[0].getWaitingCount(), 1);
        assert.equal(await inspectors[1].getWaitingChildrenCount(), 1);
        assert.equal(await inspectors[2].getWaitingCount(), 1);
      } finally {
        await Promise.all(inspectors.map((inspector) => inspector.close()));
      }
    },
  );

  // Standing parity proof, derived from lib/commands.js's own switch rather
  // than a hand-kept list. BullMQ documents API parity between its backends,
  // but that claim covers the library, not this package's forty-odd msg.cmd
  // values -- and the PostgreSQL adapter genuinely does not implement
  // everything. Adding a command therefore fails this test until it is
  // exercised here, so a gap is visible rather than discovered by a user.
  //
  // Every command is checked against the SAME expectation on both backends, and
  // each assertion is on the returned value AND on the store (an inspector Queue
  // reads what the command did). Inputs are non-default and distinguishable
  // (different names, ids, delays, priorities), so a dropped, swapped, or
  // defaulted field changes the outcome. These replace the fake-Queue mapping
  // tests that test/commands.test.js used to hold.
  //
  // Two queues: PRODUCER has no worker, so its jobs stay where the commands put
  // them; WORKER has a manual-mode worker with concurrency 1 that this test
  // drives, which is the only way to get completed and failed jobs (retryJob,
  // retryJobs, clean, stopAndRemoveAllJobs) and an active job (isMaxed).
  liveTest(
    adapter,
    "every msg.cmd in the dispatch switch behaves the same",
    { timeout: 120000 },
    async ({ store, nr }) => {
      const source = fs.readFileSync(
        path.join(__dirname, "..", "lib", "commands.js"),
        "utf8",
      );
      const declared = new Set(
        [...source.matchAll(/case "([a-zA-Z]+)":/g)].map((m) => m[1]),
      );

      const $ = scope("parity");
      const producer = adapter.inspectorQueue("paritycasts", store);
      const worker = adapter.inspectorQueue("parityworkcasts", store);
      producer.on("error", () => {});
      worker.on("error", () => {});
      try {
        await nr.deploy(
          flow(
            queueNode(adapter, store, $("queue"), "paritycasts"),
            queueNode(adapter, store, $("wqueue"), "parityworkcasts"),
            through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
            through($, "wcmd", { type: "bullmq cmd", queue: $("wqueue") }),
            through($, "flow", { type: "bullmq flow", queue: $("queue") }),
            // A Function node leaves msg.jobid as an own property whose value is
            // undefined, the way an upstream flow can, before the command node.
            through($, "legacy", { type: "bullmq cmd", queue: $("queue") }).map(
              (node) =>
                node.id === $("legacy-in-msg")
                  ? { ...node, wires: [[$("legacy-undef")]] }
                  : node,
            ),
            {
              id: $("legacy-undef"),
              type: "function",
              outputs: 1,
              func: "msg.jobid = undefined;\nreturn msg;",
              wires: [[$("legacy")]],
            },
            {
              id: $("run"),
              type: "bullmq run",
              queue: $("wqueue"),
              completionMode: "manual",
              ackTimeout: 300000,
              concurrency: 1,
              wires: [[$("active")]],
            },
            debug($("active")),
            through($, "job", { type: "bullmq job", action: "complete" }),
          ),
        );

        // Every command sent is recorded, and the set is compared with the dispatch
        // switch at the end. A command that is declared but never run fails the test.
        const exercised = new Set();
        const on =
          (name) =>
          async (cmd, fields = {}) => {
            exercised.add(cmd);
            return (await request(nr, $, name, { cmd, ...fields }, 5000))
              .payload;
          };
        const p = on("cmd");
        const w = on("wcmd");
        const ids = (jobs) => jobs.map((job) => job.id);
        // A job reply is exactly what the package's own serializeJob makes of the
        // inspector's read of the same job (no field in it is time-dependent once the
        // job has been created or has finished).
        // mode "created" is for the reply of a command that creates the job (add, addBulk,
        // upsertJobScheduler), mode "retried" for a retried job: BullMQ hands back the Job
        // object it holds in memory, which keeps null where the store omits the key
        // (opts.repeat.offset, a retried job's failedReason). Null-valued keys are dropped on
        // both sides. A created Job also has a stacktrace of null where the store reads back
        // [], and omits a delay of 0 that the store reads back; those are tolerated. Its
        // timestamp must lie in the window the request ran in.
        // Everything else must match.
        const dropNulls = (value) =>
          value && typeof value === "object" && !Array.isArray(value)
            ? Object.fromEntries(
                Object.entries(value)
                  .filter(([, item]) => item !== null)
                  .map(([key, item]) => [key, dropNulls(item)]),
              )
            : value;
        const sameAsStore = async (queue, reply, mode, window) => {
          let expected = JSON.parse(
            JSON.stringify(serializeJob(await queue.getJob(reply.id))),
          );
          let actual = asJson(reply);
          if (mode) {
            actual = dropNulls(actual);
            expected = dropNulls(expected);
          }
          if (mode === "retried") {
            // PostgreSQL clears a retried job's stored stacktrace; the Job object that
            // retry() returns keeps the old one. Redis keeps both. Not compared.
            assert.ok(Array.isArray(expected.stacktrace));
            delete actual.stacktrace;
            delete expected.stacktrace;
          }
          if (mode === "created") {
            assert.deepEqual(expected.stacktrace, []);
            assert.equal(actual.stacktrace, undefined);
            delete expected.stacktrace;
            // The creation time is taken when the job is built, so both the reply's and
            // the store's lie between the clock before and after the request.
            for (const timestamp of [actual.timestamp, expected.timestamp]) {
              assert.ok(
                window.from <= timestamp && timestamp <= window.to,
                `${reply.id}: ${timestamp} outside ${window.from}..${window.to}`,
              );
            }
            delete actual.timestamp;
            delete expected.timestamp;
            if (actual.delay === undefined && expected.delay === 0) {
              delete expected.delay;
            }
          }
          assert.deepEqual(actual, expected, reply.id);
        };
        // The producer queue's jobs by id and the names they were added with.
        const NAMES = {
          "dj-1": "seed-name",
          "dj-2": "bulk-a",
          "dj-3": "bulk-b",
          "p-1": "pri-1",
          "p-2": "pri-2",
          "p-3": "pri-3",
          "plain-1": "default",
          "lw-1": "default",
          "lw-x": "default",
          "flow-parent": "flow-parent",
          "flow-child": "flow-child",
        };
        // The ids of a page of producer jobs, after checking each job's name and shape.
        const pub = async (jobs) => {
          for (const job of jobs) {
            await sameAsStore(producer, job);
            // Flow jobs also carry parentKey, which assertPublicJob allows.
            (job.id.startsWith("flow-") ? assertPublicJob : assertJobShape)(
              job,
            );
            assert.equal(job.name, NAMES[job.id], job.id);
          }
          return ids(jobs);
        };

        // ---- PRODUCER queue: add, addBulk, getJob, getJobs, delayed, prioritized ----
        const seedFrom = Date.now();
        const seed = await p("add", {
          jobName: "seed-name",
          jobData: { k: "v" },
          payload: "ignored: jobData wins",
          command: "unrelated upstream value",
          jobopts: {
            jobId: "dj-1",
            delay: 600000,
            attempts: 3,
            backoff: { type: "exponential", delay: 1000 },
          },
        });
        const seedWindow = { from: seedFrom, to: Date.now() };
        assertJobShape(seed);
        await sameAsStore(producer, seed, "created", seedWindow);
        assert.equal(seed.id, "dj-1");
        assert.equal(seed.name, "seed-name");
        assert.deepEqual(seed.data, { k: "v" });
        assert.equal(seed.opts.attempts, 3);
        // A literal, not the serializer: the reply must carry the backoff the flow sent.
        assert.deepEqual(seed.opts.backoff, {
          type: "exponential",
          delay: 1000,
        });
        assert.equal(seed.delay, 600000);
        const storedSeed = await producer.getJob("dj-1");
        assert.equal(storedSeed.name, "seed-name");
        assert.deepEqual(storedSeed.data, { k: "v" });
        assert.equal(storedSeed.opts.attempts, 3);
        assert.equal(storedSeed.opts.delay, 600000);

        const plainFrom = Date.now();
        const plain = await p("add", {
          payload: "plain",
          jobopts: { jobId: "plain-1" },
        });
        const plainWindow = { from: plainFrom, to: Date.now() };
        assertJobShape(plain);
        await sameAsStore(producer, plain, "created", plainWindow);
        assert.equal(plain.name, "default");
        assert.deepEqual(plain.data, { payload: "plain" });
        assert.deepEqual((await producer.getJob("plain-1")).data, {
          payload: "plain",
        });

        const bulkFrom = Date.now();
        const bulk = await p("addBulk", {
          payload: [
            {
              name: "bulk-a",
              data: { n: 1 },
              opts: { jobId: "dj-2", delay: 700000 },
            },
            {
              name: "bulk-b",
              data: { n: 2 },
              opts: { jobId: "dj-3", delay: 800000, attempts: 2 },
            },
            {
              name: "pri-1",
              data: { n: 3 },
              opts: { jobId: "p-1", priority: 1 },
            },
            {
              name: "pri-2",
              data: { n: 4 },
              opts: { jobId: "p-2", priority: 2 },
            },
            {
              name: "pri-3",
              data: { n: 5 },
              opts: { jobId: "p-3", priority: 3 },
            },
          ],
        });
        assert.deepEqual(ids(bulk), ["dj-2", "dj-3", "p-1", "p-2", "p-3"]);
        assert.deepEqual(
          bulk.map((job) => job.name),
          ["bulk-a", "bulk-b", "pri-1", "pri-2", "pri-3"],
        );
        const bulkWindow = { from: bulkFrom, to: Date.now() };
        for (const job of bulk) {
          await sameAsStore(producer, job, "created", bulkWindow);
        }
        // The reply itself carries each job's own data and options.
        assert.deepEqual(
          bulk.map((job) => job.data),
          [{ n: 1 }, { n: 2 }, { n: 3 }, { n: 4 }, { n: 5 }],
        );
        assert.deepEqual(
          bulk.map((job) => [
            job.opts.delay,
            job.opts.attempts,
            job.opts.priority,
          ]),
          [
            [700000, 0, undefined],
            [800000, 2, undefined],
            [undefined, 0, 1],
            [undefined, 0, 2],
            [undefined, 0, 3],
          ],
        );
        const storedBulk = await producer.getJob("dj-3");
        assert.equal(storedBulk.name, "bulk-b");
        assert.deepEqual(storedBulk.data, { n: 2 });
        assert.equal(storedBulk.opts.attempts, 2);
        assert.equal(storedBulk.opts.delay, 800000);
        assert.equal((await producer.getJob("p-2")).opts.priority, 2);

        // A bulk entry without opts gets its id from the store, and the reply must carry it.
        // The job is removed at once, so the counts below do not change.
        const generatedFrom = Date.now();
        const generatedReply = await p("addBulk", {
          payload: [{ name: "bulk-gen", data: { n: 9 } }],
        });
        assert.equal(generatedReply.length, 1);
        const [generated] = generatedReply;
        assert.equal(typeof generated.id, "string");
        assertJobShape(generated);
        assert.equal(generated.name, "bulk-gen");
        assert.deepEqual(generated.data, { n: 9 });
        await sameAsStore(producer, generated, "created", {
          from: generatedFrom,
          to: Date.now(),
        });
        assert.ok(generated.id.length > 0, "a generated id");
        const storedGenerated = await producer.getJob(generated.id);
        assert.equal(storedGenerated.name, "bulk-gen");
        assert.deepEqual(storedGenerated.data, { n: 9 });
        await producer.remove(generated.id);
        await assertJobGone(producer, generated.id);

        const fetchedPlain = await p("getJob", { jobId: "dj-2" });
        // Replies carry exactly the public job fields: none of BullMQ's internals
        // (stalledCounter, token, queue, scripts, ...) leak through.
        for (const reply of [
          fetchedPlain,
          ...(await p("getJobs", { types: ["delayed"] })),
          ...(await p("getDelayed")),
          ...bulk,
        ]) {
          assertJobShape(reply);
        }
        // jobid: "" is an empty legacy field, which must not shadow jobId.
        const fetched = await p("getJob", { jobId: "dj-2", jobid: "" });
        assertJobShape(fetched);
        await sameAsStore(producer, fetched);
        assert.equal(fetched.id, "dj-2");
        assert.equal(fetched.name, "bulk-a");
        assert.deepEqual(fetched.data, { n: 1 });
        // A legacy jobid that is empty is ignored, not rejected: no jobId, no job.
        assert.deepEqual(await p("getJob", { jobid: "" }), UNDEFINED);
        // An own msg.jobid of undefined next to a valid jobId is ignored as well.
        exercised.add("getJob");
        const legacy = (
          await request(nr, $, "legacy", { cmd: "getJob", jobId: "dj-2" }, 5000)
        ).payload;
        assertJobShape(legacy);
        await sameAsStore(producer, legacy);
        assert.equal(legacy.id, "dj-2");
        assert.equal(legacy.name, "bulk-a");
        assert.deepEqual(
          await p("getJob", { jobId: "no-such-job" }),
          UNDEFINED,
        );

        // Delayed jobs sort by the time they are due: dj-1 (600 s), dj-2, dj-3. The delays
        // are far beyond the body deadline, so the changeDelay order check below cannot race them.
        assert.deepEqual(await pub(await p("getDelayed")), [
          "dj-1",
          "dj-2",
          "dj-3",
        ]);
        assert.deepEqual(
          await pub(await p("getDelayed", { start: 1, end: 1 })),
          ["dj-2"],
        );
        // A page of three at an offset of two holds only the last of the three.
        assert.deepEqual(
          await pub(await p("getDelayed", { start: 2, end: 4 })),
          ["dj-3"],
        );
        // With six delayed jobs the same page is full: the third to fifth jobs. The three
        // extra jobs are due after dj-3 and are removed again at once.
        const extraDelayed = ["dj-4", "dj-5", "dj-6"];
        for (const [index, jobId] of extraDelayed.entries()) {
          await producer.add("extra", jobId, {
            jobId,
            delay: 900000 + index * 100000,
          });
        }
        assert.deepEqual(ids(await p("getDelayed", { start: 2, end: 4 })), [
          "dj-3",
          "dj-4",
          "dj-5",
        ]);
        for (const jobId of extraDelayed) {
          await producer.remove(jobId);
        }
        assert.deepEqual(
          await pub(await p("getDelayed", { start: 0, end: 1 })),
          ["dj-1", "dj-2"],
        );
        // A page wider than two jobs, so a cap on the page size cannot pass.
        assert.deepEqual(
          await pub(await p("getDelayed", { start: 0, end: 2 })),
          ["dj-1", "dj-2", "dj-3"],
        );
        // getJobs defaults to newest first (asc false) and to every state.
        assert.deepEqual(
          await pub(await p("getJobs", { types: ["delayed"] })),
          ["dj-3", "dj-2", "dj-1"],
        );
        assert.deepEqual(
          await pub(await p("getJobs", { types: ["delayed"], asc: true })),
          ["dj-1", "dj-2", "dj-3"],
        );
        assert.deepEqual(
          await pub(
            await p("getJobs", {
              types: ["delayed"],
              start: 1,
              end: 1,
              asc: true,
            }),
          ),
          ["dj-2"],
        );
        assert.deepEqual(
          await pub(
            await p("getJobs", { types: ["delayed"], start: 0, end: 1 }),
          ),
          ["dj-3", "dj-2"],
        );
        // getDelayedCount counts the delayed jobs due strictly before msg.timestamp, and
        // every delayed job without it. The three jobs are due 100 s apart.
        const due = [];
        for (const jobId of ["dj-1", "dj-2", "dj-3"]) {
          const { timestamp, opts } = await producer.getJob(jobId);
          due.push(timestamp + opts.delay);
        }
        assert.ok(due[0] < due[1] && due[1] < due[2], "known due times");
        const between = due[0] + 1000;
        for (const [timestamp, count] of [
          [undefined, 3],
          [between, 1],
          [due[0] - 1000, 0],
          [due[2] + 1000, 3],
        ]) {
          const reply = await p(
            "getDelayedCount",
            timestamp === undefined ? {} : { timestamp },
          );
          assert.equal(reply, count);
          assert.equal(reply, await producer.getDelayedCount(timestamp));
        }
        // The bound is exclusive: a job due exactly at the timestamp is not counted.
        assert.equal(await p("getDelayedCount", { timestamp: due[0] }), 0);
        assert.equal(await p("getDelayedCount", { timestamp: due[0] + 1 }), 1);
        // A flow parent whose child has not run waits in "waiting-children", a state
        // that the default (no types) query must include.
        await request(nr, $, "flow", {
          payload: {
            name: "flow-parent",
            queueName: "paritycasts",
            data: { role: "parent" },
            opts: { jobId: "flow-parent" },
            children: [
              {
                name: "flow-child",
                queueName: "paritycasts",
                data: { role: "child" },
                opts: { jobId: "flow-child" },
              },
            ],
          },
        });
        assert.equal(
          await p("getJobState", { jobId: "flow-parent" }),
          "waiting-children",
        );
        // The order is BullMQ's own for the default query, and the child's parentKey is
        // the raw value on the stored job (read from the inspector, not via serializeJob).
        const everyJob = await p("getJobs");
        assert.deepEqual(
          await pub(everyJob),
          ids(await producer.getJobs(undefined, 0, -1, false)),
        );
        const storedChild = await producer.getJob("flow-child");
        assert.match(storedChild.parentKey, /flow-parent/);
        assert.equal(
          everyJob.find((job) => job.id === "flow-child").parentKey,
          storedChild.parentKey,
        );
        assert.deepEqual((await pub(everyJob)).sort(), [
          "dj-1",
          "dj-2",
          "dj-3",
          "flow-child",
          "flow-parent",
          "p-1",
          "p-2",
          "p-3",
          "plain-1",
        ]);
        // Removing the parent takes its child with it.
        assert.equal(await p("removeJob", { jobId: "flow-parent" }), true);
        await assertJobGone(producer, "flow-child");

        const prioritized = await p("getPrioritized");
        assert.deepEqual(ids(prioritized), ["p-1", "p-2", "p-3"]);
        assert.deepEqual(
          prioritized.map((job) => job.name),
          ["pri-1", "pri-2", "pri-3"],
        );
        prioritized.forEach((job) => assertJobShape(job));
        assert.deepEqual(
          await pub(await p("getPrioritized", { start: 1, end: 2 })),
          ["p-2", "p-3"],
        );
        assert.deepEqual(
          await pub(await p("getPrioritized", { start: 0, end: 0 })),
          ["p-1"],
        );
        // A page of three at an offset of two holds only the last of the three.
        assert.deepEqual(
          await pub(await p("getPrioritized", { start: 2, end: 4 })),
          ["p-3"],
        );
        // With a fourth prioritized job, a page that ends inside the list must stop at its
        // end index: { start: 1, end: 2 } is two jobs, not three. The job is then removed.
        await p("add", {
          jobName: "pri-4",
          payload: "fourth",
          jobopts: { jobId: "p-4", priority: 4 },
        });
        assert.deepEqual(
          await pub(await p("getPrioritized", { start: 1, end: 2 })),
          ["p-2", "p-3"],
        );
        assert.equal(await p("removeJob", { jobId: "p-4" }), true);

        assert.equal(await p("getJobState", { jobId: "dj-1" }), "delayed");
        assert.equal(await p("getJobState", { jobId: "p-1" }), "prioritized");
        assert.equal(await p("getJobState", { jobId: "plain-1" }), "waiting");
        assert.deepEqual(
          await p("getJobCounts", { types: ["delayed", "prioritized"] }),
          { delayed: 3, prioritized: 3 },
        );
        const allCounts = await p("getJobCounts");
        // With no types, every state is counted, the same as BullMQ's own default.
        assert.deepEqual(allCounts, await producer.getJobCounts());
        assert.equal(allCounts.prioritized, 3);
        assert.equal(allCounts.delayed, 3);
        assert.equal(allCounts.waiting, 1);
        assert.equal(allCounts.completed, 0);
        assert.equal("paused" in allCounts, false);
        assert.deepEqual(
          await p("getCountsPerPriority", { priorities: [1, 3, 9] }),
          {
            1: 1,
            3: 1,
            9: 0,
          },
        );

        // ---- logs: more entries than one page ----
        for (let row = 1; row <= 6; row += 1) {
          assert.equal(
            await p("addJobLog", { jobId: "dj-1", logRow: `row-${row}` }),
            row,
          );
        }
        // keepLogs trims the log to its newest five entries.
        assert.equal(
          await p("addJobLog", { jobId: "dj-1", logRow: "row-7", keepLogs: 5 }),
          5,
        );
        const rows = ["row-3", "row-4", "row-5", "row-6", "row-7"];
        assert.deepEqual(await producer.getJobLogs("dj-1"), {
          logs: rows,
          count: 5,
        });
        assert.deepEqual(await p("getJobLogs", { jobId: "dj-1" }), {
          logs: rows,
          count: 5,
        });
        assert.deepEqual(
          await p("getJobLogs", { jobId: "dj-1", start: 1, end: 2 }),
          { logs: ["row-4", "row-5"], count: 5 },
        );
        assert.deepEqual(
          await p("getJobLogs", {
            jobId: "dj-1",
            start: 0,
            end: 1,
            asc: false,
          }),
          { logs: ["row-7", "row-6"], count: 5 },
        );
        assert.deepEqual(
          await p("getJobLogs", {
            jobId: "dj-1",
            start: 1,
            end: 2,
            asc: false,
          }),
          { logs: ["row-6", "row-5"], count: 5 },
        );

        // ---- priorities, delay changes, promotion ----
        // lifo does not change a non-zero priority: the job stays prioritized at 9.
        const reprioritized = await p("changePriority", {
          jobId: "p-3",
          priority: 9,
          lifo: true,
        });
        assertJobShape(reprioritized);
        await sameAsStore(producer, reprioritized);
        assert.equal(reprioritized.id, "p-3");
        assert.equal(reprioritized.name, "pri-3");
        // The reply describes the job after the change.
        assert.equal(reprioritized.priority, 9);
        assert.equal((await producer.getJob("p-3")).priority, 9);
        assert.deepEqual(
          await p("getCountsPerPriority", { priorities: [3, 9] }),
          {
            3: 0,
            9: 1,
          },
        );
        // Counts above one: two more jobs share priority 7.
        for (const jobId of ["pp-a", "pp-b"]) {
          await p("add", { payload: jobId, jobopts: { jobId, priority: 7 } });
        }
        assert.deepEqual(
          await p("getCountsPerPriority", { priorities: [3, 7, 9] }),
          { 3: 0, 7: 2, 9: 1 },
        );
        assert.deepEqual(await producer.getCountsPerPriority([3, 7, 9]), {
          3: 0,
          7: 2,
          9: 1,
        });
        // lifo only matters when the new priority is 0: the job joins the front of
        // the waiting list (processed first) instead of the back.
        for (const [jobId, priority] of [
          ["lw-1", 0],
          ["lw-x", 5],
        ]) {
          await p("add", { payload: jobId, jobopts: { jobId, priority } });
        }
        await p("changePriority", { jobId: "lw-x", priority: 0, lifo: true });
        assert.deepEqual(ids(await producer.getWaiting()), [
          "lw-x",
          "plain-1",
          "lw-1",
        ]);
        // With lifo: false the job joins the back of the waiting list instead.
        await p("add", {
          payload: "lw-y",
          jobopts: { jobId: "lw-y", priority: 5 },
        });
        await p("changePriority", { jobId: "lw-y", priority: 0, lifo: false });
        assert.deepEqual(ids(await producer.getWaiting()), [
          "lw-x",
          "plain-1",
          "lw-1",
          "lw-y",
        ]);
        // Removed again, so the later waiting-list checks do not change.
        await producer.remove("lw-y");

        // A delay under one second is kept exactly. The checks read the delay field, not
        // the job's state, so the job becoming due does not matter; it is removed at once.
        await producer.add("short", "cd-short", {
          jobId: "cd-short",
          delay: 600000,
        });
        const shortened = await p("changeDelay", {
          jobId: "cd-short",
          delay: 500,
        });
        assert.equal(shortened.delay, 500);
        assert.equal((await producer.getJob("cd-short")).delay, 500);
        await producer.remove("cd-short");

        const changed = await p("changeDelay", {
          jobId: "dj-2",
          delay: 300500,
        });
        assertJobShape(changed);
        await sameAsStore(producer, changed);
        assert.equal(changed.name, "bulk-a");
        assert.equal(changed.delay, 300500);
        assert.equal((await producer.getJob("dj-2")).delay, 300500);
        assert.deepEqual(await pub(await p("getDelayed")), [
          "dj-2",
          "dj-1",
          "dj-3",
        ]);

        const promoted = await p("promoteJob", { jobId: "dj-3" });
        assertJobShape(promoted);
        await sameAsStore(producer, promoted);
        assert.equal(promoted.id, "dj-3");
        assert.equal(promoted.name, "bulk-b");
        assert.equal(promoted.delay, 0);
        assert.equal(await producer.getJobState("dj-3"), "waiting");
        assert.equal(await producer.getJobState("dj-1"), "delayed");
        assert.deepEqual(await p("promoteJobs"), UNDEFINED);
        assert.equal(await producer.getJobState("dj-1"), "waiting");
        assert.equal(await producer.getJobState("dj-2"), "waiting");
        assert.equal(await producer.getDelayedCount(), 0);
        // A waiting-only query, whole and one page at a time.
        assert.deepEqual(
          (await pub(await p("getJobs", { types: ["waiting"] }))).sort(),
          ["dj-1", "dj-2", "dj-3", "lw-1", "lw-x", "plain-1"],
        );
        // Each page is what BullMQ itself returns for the same arguments (the two backends
        // order a waiting page differently, so the ids are compared per backend).
        for (const [start, end, length] of [
          [1, 2, 2],
          [2, 3, 2],
          [4, 9, 2],
        ]) {
          const page = await pub(
            await p("getJobs", { types: ["waiting"], start, end, asc: true }),
          );
          assert.equal(page.length, length);
          assert.deepEqual(
            page,
            ids(await producer.getJobs(["waiting"], start, end, true)),
          );
        }

        // ---- missing jobs: the documented error, through Catch ----
        for (const [cmd, fields] of [
          ["getJobState", {}],
          ["removeJob", {}],
          ["retryJob", { state: "completed" }],
          ["changeDelay", { delay: 1000 }],
          ["promoteJob", {}],
          ["changePriority", { priority: 2 }],
        ]) {
          exercised.add(cmd);
          await assert.rejects(
            request(
              nr,
              $,
              "cmd",
              { cmd, jobId: "no-such-job", ...fields },
              5000,
            ),
            /cmd failed: (Error: )?Job not found: no-such-job$/,
            cmd,
          );
        }

        // ---- deduplication ----
        await p("add", {
          payload: "dedup me",
          jobopts: { jobId: "dd-1", deduplication: { id: "dedup-x" } },
        });
        assert.equal(
          await p("getDeduplicationJobId", { deduplicationId: "dedup-x" }),
          "dd-1",
        );
        assert.equal(
          await p("getDeduplicationJobId", { deduplicationId: "dedup-none" }),
          null,
        );
        assert.equal(
          await p("removeDeduplicationKey", { deduplicationId: "dedup-x" }),
          1,
        );
        assert.equal(await producer.getDeduplicationJobId("dedup-x"), null);
        // Clearing the key leaves the job itself queued.
        assert.equal(await producer.getJobState("dd-1"), "waiting");
        assert.equal(
          await p("removeDeduplicationKey", { deduplicationId: "dedup-x" }),
          0,
        );

        // ---- queue state: pause, concurrency, rate limits ----
        assert.equal(await p("isPaused"), false);
        assert.equal(await p("pause"), true);
        assert.equal(await p("isPaused"), true);
        assert.equal(await producer.isPaused(), true);
        assert.equal(await p("resume"), true);
        assert.equal(await producer.isPaused(), false);

        assert.equal(await p("getGlobalConcurrency"), null);
        assert.equal(await p("setGlobalConcurrency", { concurrency: 7 }), true);
        assert.equal(await p("getGlobalConcurrency"), 7);
        assert.equal(await producer.getGlobalConcurrency(), 7);
        assert.equal(await p("removeGlobalConcurrency"), 1);
        assert.equal(await producer.getGlobalConcurrency(), null);
        assert.equal(await p("removeGlobalConcurrency"), 0);

        // The documented { max, duration } object in msg.payload is accepted too.
        assert.equal(
          await p("setGlobalRateLimit", {
            payload: { max: 7, duration: 3000 },
          }),
          true,
        );
        assert.deepEqual(await p("getGlobalRateLimit"), {
          max: 7,
          duration: 3000,
        });
        assert.deepEqual(await producer.getGlobalRateLimit(), {
          max: 7,
          duration: 3000,
        });
        assert.equal(
          await p("setGlobalRateLimit", { max: 2, duration: 1000 }),
          true,
        );
        assert.deepEqual(await producer.getGlobalRateLimit(), {
          max: 2,
          duration: 1000,
        });
        assert.equal(await p("removeGlobalRateLimit"), 2);
        assert.equal(await producer.getGlobalRateLimit(), null);
        assert.equal(await p("removeGlobalRateLimit"), 0);

        assert.equal(await p("rateLimit", { duration: 45000 }), true);
        const ttl = await p("getRateLimitTtl", { maxJobs: 1 });
        assert.ok(ttl > 30000 && ttl <= 45000, `rate limit ttl ${ttl}`);
        assert.equal(await p("removeRateLimitKey"), 1);
        assert.equal(await p("getRateLimitTtl", { maxJobs: 1 }), 0);
        assert.equal(await p("removeRateLimitKey"), 0);

        // ---- misc reads ----
        assert.equal(
          await p("getVersion"),
          `bullmq:${require("../package.json").dependencies.bullmq}`,
        );
        const metrics = await p("exportPrometheusMetrics");
        assert.match(metrics, /queue="paritycasts"/);
        assert.equal(await p("isMaxed"), false);

        // ---- removeJob, drain ----
        assert.equal(await p("removeJob", { jobId: "plain-1" }), true);
        await assertJobGone(producer, "plain-1");
        await assert.rejects(
          request(nr, $, "cmd", { cmd: "removeJob", jobId: "plain-1" }, 5000),
          /Job not found: plain-1$/,
        );
        await p("add", {
          payload: "late",
          jobopts: { jobId: "dj-late", delay: 600000 },
        });
        // drain keeps delayed jobs by default and removes them with delayed: true. It also
        // removes prioritized jobs, which a worker would otherwise still process.
        assert.ok(
          (await producer.getJobCounts("prioritized")).prioritized > 0,
          "prioritized jobs exist before drain",
        );
        assert.equal(await p("drain"), true);
        assert.equal((await producer.getJobCounts("waiting")).waiting, 0);
        assert.equal(
          (await producer.getJobCounts("prioritized")).prioritized,
          0,
        );
        assert.equal(await producer.getDelayedCount(), 1);
        // drain with delayed: true removes waiting and prioritized jobs too, not only
        // the delayed ones.
        await p("add", { payload: "w", jobopts: { jobId: "dr-w" } });
        await p("add", {
          payload: "pr",
          jobopts: { jobId: "dr-p", priority: 5 },
        });
        assert.deepEqual(
          await producer.getJobCounts("waiting", "prioritized", "delayed"),
          { waiting: 1, prioritized: 1, delayed: 1 },
        );
        assert.equal(await p("drain", { delayed: true }), true);
        assert.deepEqual(
          await producer.getJobCounts("waiting", "prioritized", "delayed"),
          { waiting: 0, prioritized: 0, delayed: 0 },
        );

        // ---- Job Schedulers ----
        const base = Date.now() + 3600000;
        const firstJobs = [];
        const upsertWindows = [];
        const PATTERN = {
          "s-1": "* * * * *",
          "s-2": "*/5 * * * *",
          "s-3": "* * * * *",
          "s-4": "*/10 * * * *",
        };
        const TZ = {
          "s-1": "UTC",
          "s-2": "Pacific/Auckland",
          "s-3": "Asia/Tokyo",
          "s-4": "Europe/Paris",
        };
        for (const [k, tz] of [
          [1, "UTC"],
          [2, "Pacific/Auckland"],
          [3, "Asia/Tokyo"],
          [4, "Europe/Paris"],
        ]) {
          const upsertFrom = Date.now();
          const first = await p("upsertJobScheduler", {
            schedulerId: `s-${k}`,
            repeat: {
              pattern: PATTERN[`s-${k}`],
              tz,
              startDate: base + k * 3600000,
            },
            template: {
              name: `tpl-${k}`,
              data: { k },
              opts: { attempts: k + 1 },
            },
          });
          assert.equal(first.name, `tpl-${k}`);
          assert.deepEqual(first.data, { k });
          firstJobs.push(first);
          upsertWindows.push({ from: upsertFrom, to: Date.now() });
        }
        const scheduler = await p("getJobScheduler", { schedulerId: "s-2" });
        // Scheduler replies carry exactly the public scheduler fields (no template), and
        // the upsert's reply is the scheduler's first job.
        for (const reply of [scheduler, ...(await p("getJobSchedulers"))]) {
          assert.deepEqual(Object.keys(reply).sort(), SCHEDULER_KEYS);
        }
        for (const [index, first] of firstJobs.entries()) {
          assertJobShape(first);
          await sameAsStore(producer, first, "created", upsertWindows[index]);
          assert.match(first.id, new RegExp(`^repeat:s-${index + 1}:\\d+`));
          assert.equal(
            (await producer.getJob(first.id)).name,
            `tpl-${index + 1}`,
          );
        }
        assert.equal(scheduler.key, "s-2");
        assert.equal(scheduler.pattern, "*/5 * * * *");
        assert.equal(scheduler.tz, "Pacific/Auckland");
        assert.equal(scheduler.name, "tpl-2");
        // Every scheduler keeps the exact requested start date, in the reply and in the store.
        for (const k of [1, 2, 3, 4]) {
          const expected = base + k * 3600000;
          assert.equal(
            (await p("getJobScheduler", { schedulerId: `s-${k}` })).startDate,
            expected,
          );
          assert.equal(
            (await producer.getJobScheduler(`s-${k}`)).startDate,
            expected,
          );
        }
        const storedScheduler = await producer.getJobScheduler("s-2");
        assert.equal(storedScheduler.tz, "Pacific/Auckland");
        assert.equal(storedScheduler.pattern, "*/5 * * * *");
        assert.equal(storedScheduler.template.data.k, 2);
        assert.equal(storedScheduler.template.opts.attempts, 3);
        assert.equal(await p("getJobSchedulersCount"), 4);
        // Schedulers sort by next run; the default is ascending, unlike getJobs.
        // The keys of a list of schedulers. Each reply is compared whole with what the
        // package's own serializeScheduler makes of the inspector's read of the same
        // scheduler, and its fields are checked against what was configured.
        const keys = async (list) => {
          const result = [];
          for (const item of list) {
            assert.deepEqual(Object.keys(item).sort(), SCHEDULER_KEYS);
            assert.equal(item.pattern, PATTERN[item.key]);
            assert.equal(item.name, `tpl-${item.key.slice(2)}`);
            assert.equal(item.tz, TZ[item.key]);
            assert.deepEqual(
              asJson(item),
              JSON.parse(
                JSON.stringify(
                  serializeScheduler(await producer.getJobScheduler(item.key)),
                ),
              ),
            );
            result.push(item.key);
          }
          return result;
        };
        // The single lookup is held to the same whole-reply check.
        assert.deepEqual(await keys([scheduler]), ["s-2"]);
        assert.deepEqual(await keys(await p("getJobSchedulers")), [
          "s-1",
          "s-2",
          "s-3",
          "s-4",
        ]);
        assert.deepEqual(
          await keys(await p("getJobSchedulers", { start: 1, end: 1 })),
          ["s-2"],
        );
        assert.deepEqual(
          await keys(
            await p("getJobSchedulers", { start: 0, end: 1, asc: false }),
          ),
          ["s-4", "s-3"],
        );
        // Descending pages of two and of three at a non-zero offset.
        assert.deepEqual(
          await keys(
            await p("getJobSchedulers", { start: 1, end: 2, asc: false }),
          ),
          ["s-3", "s-2"],
        );
        assert.deepEqual(
          await keys(
            await p("getJobSchedulers", { start: 1, end: 3, asc: false }),
          ),
          ["s-3", "s-2", "s-1"],
        );
        // Removing a scheduler also removes its pending job.
        assert.equal(await producer.getJobState(firstJobs[1].id), "delayed");
        assert.equal(
          await p("removeJobScheduler", { schedulerId: "s-2" }),
          true,
        );
        await assertJobGone(producer, firstJobs[1].id);
        assert.equal(await p("getJobSchedulersCount"), 3);
        assert.equal(await producer.getJobSchedulersCount(), 3);
        assert.deepEqual(await keys(await p("getJobSchedulers")), [
          "s-1",
          "s-3",
          "s-4",
        ]);
        assert.equal(await producer.getJobScheduler("s-2"), undefined);
        // Gone: a second lookup finds nothing and a second removal reports false.
        assert.deepEqual(
          await p("getJobScheduler", { schedulerId: "s-2" }),
          UNDEFINED,
        );
        assert.equal(
          await p("removeJobScheduler", { schedulerId: "s-2" }),
          false,
        );

        // ---- WORKER queue: finished jobs and an active job ----
        let lastActive;
        // Worker jobs are named differently from their ids, so a name cannot pass for an id.
        const wname = (jobId) => `name-${jobId}`;
        // The wait for a job's activation is armed (cursor plus job-specific predicate)
        // BEFORE the add that causes it, then both the add's reply and the activation
        // are awaited, so a fast activation cannot be missed.
        async function addAndActivate(jobId, fields = {}) {
          // Promise.all evaluates its inputs in order: the wait is registered first, then
          // the add starts, and both outcomes are observed.
          const [activation] = await Promise.all([
            nr.waitFor(
              "debug",
              (d) => d.id === $("active") && d.msg.bull.jobId === jobId,
              { ms: 10000, after: lastActive?.seq },
            ),
            w("add", {
              jobName: wname(jobId),
              payload: jobId,
              jobopts: { jobId },
              ...fields,
            }),
          ]);
          lastActive = activation;
          return lastActive.data.msg;
        }
        // Adds the job, waits for its activation, and finishes it. The NEXT activation
        // (concurrency 1) proves that the previous job is final in the store, so no
        // store polling is needed; the last job here stays active on purpose.
        async function finish(jobId, action) {
          const active = await addAndActivate(jobId);
          if (action === "complete") {
            await request(nr, $, "job", {
              ...active,
              cmd: "complete",
              result: `result-${jobId}`,
            });
          } else {
            await nr.send($("job-in"), {
              ...active,
              cmd: "fail",
              error: `failure-${jobId}`,
            });
          }
        }
        // getRateLimitTtl with a global limit of 7 per minute: one job activated (an
        // active job counts against the limit), so the TTL is positive when the question
        // is "have 1 jobs run?" and 0 when it is "have 7?". removeOnComplete keeps this
        // job out of the finished-job counts below.
        assert.equal(
          await w("setGlobalRateLimit", { max: 7, duration: 60000 }),
          true,
        );
        const limited = await addAndActivate("rl-1", {
          jobopts: { jobId: "rl-1", removeOnComplete: true },
        });
        const limitTtl = await w("getRateLimitTtl", { maxJobs: 1 });
        assert.ok(limitTtl > 0 && limitTtl <= 60000, `limit ttl ${limitTtl}`);
        assert.equal(await w("getRateLimitTtl", { maxJobs: 7 }), 0);
        assert.equal(await w("removeGlobalRateLimit"), 2);
        assert.equal(await w("removeGlobalRateLimit"), 0);
        await request(nr, $, "job", {
          ...limited,
          cmd: "complete",
          result: "rl",
        });
        const finished = {};
        let sentinel;
        for (const [jobId, action] of [
          ["c-a", "complete"],
          ["c-b", "complete"],
          ["c-c", "complete"],
          ["c-d", "complete"],
          ["c-e", "complete"],
          ["c-f", "complete"],
          ["c-g", "complete"],
          ["c-h", "complete"],
          ["f-a", "fail"],
          ["f-b", "fail"],
          ["f-c", "fail"],
          ["f-d", "fail"],
          ["f-e", "fail"],
          ["f-f", "fail"],
          ["s-active", "none"],
        ]) {
          if (action === "none") {
            sentinel = await addAndActivate(jobId);
          } else {
            await finish(jobId, action);
          }
        }
        for (const jobId of ["c-a", "c-b", "c-c", "c-d", "c-e", "f-a", "f-b"]) {
          finished[jobId] = await worker.getJob(jobId);
        }
        assert.equal(await worker.getJobState("c-a"), "completed");
        assert.equal(await worker.getJobState("f-d"), "failed");
        assert.ok(finished["c-c"].finishedOn > finished["c-b"].finishedOn);
        assert.ok(finished["f-b"].finishedOn > finished["f-a"].finishedOn);

        assert.equal(await w("getJobState", { jobId: "c-a" }), "completed");
        assert.equal(await w("getJobState", { jobId: "f-a" }), "failed");
        assert.equal(await w("getJobState", { jobId: "s-active" }), "active");
        assert.deepEqual(
          await w("getJobCounts", { types: ["completed", "failed", "active"] }),
          { completed: 8, failed: 6, active: 1 },
        );
        await w("add", {
          jobName: wname("w-delayed"),
          payload: "w-delayed",
          jobopts: { jobId: "w-delayed", delay: 600000 },
        });
        const finishedIds = [
          "c-a",
          "c-b",
          "c-c",
          "c-d",
          "c-e",
          "c-f",
          "c-g",
          "c-h",
          "f-a",
          "f-b",
          "f-c",
          "f-d",
          "f-e",
          "f-f",
        ];
        // The ids of a list of worker jobs, after checking each one's public fields.
        const wpub = async (jobs) => {
          for (const job of jobs) {
            await sameAsStore(worker, job);
            assertPublicJob(job);
            assert.equal(job.name, wname(job.id), job.id);
          }
          return ids(jobs);
        };
        // Several states at once, and every state when no types are given.
        assert.deepEqual(
          (
            await wpub(
              await w("getJobs", { types: ["completed", "failed", "delayed"] }),
            )
          ).sort(),
          [...finishedIds, "w-delayed"].sort(),
        );
        assert.deepEqual(
          (
            await wpub(await w("getJobs", { types: ["delayed", "active"] }))
          ).sort(),
          ["s-active", "w-delayed"],
        );
        const everyWorkerJob = await wpub(await w("getJobs"));
        assert.deepEqual(
          everyWorkerJob,
          ids(await worker.getJobs(undefined, 0, -1, false)),
        );
        assert.deepEqual(
          [...everyWorkerJob].sort(),
          [...finishedIds, "s-active", "w-delayed"].sort(),
        );
        // Several states with a page and a direction, all at once.
        for (const asc of [true, false]) {
          const page = await wpub(
            await w("getJobs", {
              types: ["completed", "failed"],
              start: 2,
              end: 4,
              asc,
            }),
          );
          // BullMQ applies the range to each state: three completed and three failed.
          assert.equal(page.length, 6);
          assert.deepEqual(
            page,
            ids(await worker.getJobs(["completed", "failed"], 2, 4, asc)),
          );
        }
        // The exported samples are the store's own job counts, state by state.
        const counts = await worker.getJobCounts();
        const metricsText = await w("exportPrometheusMetrics");
        const samples = {};
        for (const line of metricsText.split("\n")) {
          if (!line.startsWith("bullmq_job_count")) {
            continue;
          }
          // Every sample line of the family is well formed and names this queue.
          const sample = line.match(
            /^bullmq_job_count\{queue="parityworkcasts", state="([a-z-]+)"\} (\d+)$/,
          );
          assert.ok(sample, `malformed sample: ${line}`);
          assert.equal(sample[1] in samples, false, `repeated state: ${line}`);
          samples[sample[1]] = Number(sample[2]);
        }
        assert.deepEqual(samples, counts);
        // The whole export, including the completed and failed totals, is what BullMQ
        // itself exports for this queue while it is stable.
        assert.equal(metricsText, await worker.exportPrometheusMetrics());
        assert.match(metricsText, /bullmq_job_completed_total/);
        const failedJob = await w("getJob", { jobId: "f-a" });
        assertPublicJob(failedJob);
        await sameAsStore(worker, failedJob);
        assert.equal(failedJob.name, wname("f-a"));
        assert.equal(failedJob.failedReason, "failure-f-a");
        assert.equal(
          (await w("getJob", { jobId: "c-a" })).returnvalue,
          "result-c-a",
        );

        // isMaxed: true only while the one active job fills the global concurrency of 1.
        assert.equal(await w("isMaxed"), false);
        assert.equal(await w("setGlobalConcurrency", { concurrency: 1 }), true);
        assert.equal(await w("isMaxed"), true);
        assert.equal(await w("removeGlobalConcurrency"), 1);
        assert.equal(await w("isMaxed"), false);

        // retryJob with state "completed": BullMQ's default is "failed", so a dropped
        // state makes this command fail instead of moving the job.
        const retried = await w("retryJob", {
          jobId: "c-a",
          state: "completed",
        });
        assertPublicJob(retried);
        await sameAsStore(worker, retried, "retried");
        assert.equal(retried.id, "c-a");
        assert.equal(retried.name, wname("c-a"));
        assert.equal(await worker.getJobState("c-a"), "waiting");
        // Without msg.state a failed job is retried (the default).
        await w("retryJob", { jobId: "f-a" });
        assert.equal(await worker.getJobState("f-a"), "waiting");
        // An explicit "failed" is forwarded as given.
        // The failed job's stacktrace, read before the retry: the reply carries it (the
        // store may clear it afterwards, as PostgreSQL does).
        const stackBefore = (await worker.getJob("f-f")).stacktrace;
        assert.ok(stackBefore.length > 0);
        const explicit = await w("retryJob", { jobId: "f-f", state: "failed" });
        assert.deepEqual(explicit.stacktrace, stackBefore);
        assert.equal(explicit.id, "f-f");
        assert.equal(explicit.name, wname("f-f"));
        assert.deepEqual(explicit.data, { payload: "f-f" });
        // A retried job keeps the record of its earlier run.
        assertJobShape(explicit, ["failedReason", "finishedOn", "processedOn"]);
        await sameAsStore(worker, explicit, "retried");
        assert.equal(await worker.getJobState("f-f"), "waiting");
        // A completed job is not a failed one: the default state refuses it.
        await assert.rejects(
          request(nr, $, "wcmd", { cmd: "retryJob", jobId: "c-b" }, 5000),
          /wcmd failed:/,
        );
        assert.equal(await worker.getJobState("c-b"), "completed");

        // retryJobs: state and timestamp select which finished jobs are moved.
        // c-b finished before c-c, so a timestamp at c-b's finish retries only c-b,
        // and a failed job is left alone because the state is "completed".
        assert.deepEqual(
          await w("retryJobs", {
            opts: {
              state: "completed",
              timestamp: finished["c-b"].finishedOn,
              count: 1,
            },
          }),
          UNDEFINED,
        );
        assert.equal(await worker.getJobState("c-b"), "waiting");
        assert.equal(await worker.getJobState("c-c"), "completed");
        assert.equal(await worker.getJobState("f-b"), "failed");
        // Failed jobs finished at or before f-b's finish: f-b, but not f-c or f-d.
        await w("retryJobs", {
          opts: { state: "failed", timestamp: finished["f-b"].finishedOn },
        });
        assert.equal(await worker.getJobState("f-b"), "waiting");
        assert.equal(await worker.getJobState("f-c"), "failed");
        assert.equal(await worker.getJobState("f-d"), "failed");
        // Both states populated: five retried jobs wait, three jobs are still failed.
        assert.deepEqual(
          await w("getJobCounts", { types: ["waiting", "failed"] }),
          { waiting: 5, failed: 3 },
        );

        // clean: grace keeps recent jobs, limit caps the count, state picks the set.
        assert.deepEqual(
          await w("clean", { grace: 3600000, limit: 5, state: "completed" }),
          [],
        );
        assert.equal(await worker.getJobState("c-c"), "completed");
        // Six completed jobs are left (c-c to c-h). Grace, limit and state together take
        // exactly two; a limit alone takes one; the defaults (grace 0, limit 1000, state
        // completed) take the other three.
        const cleanedA = await w("clean", {
          grace: 10,
          limit: 2,
          state: "completed",
        });
        assert.equal(cleanedA.length, 2);
        assert.equal((await worker.getJobCounts("completed")).completed, 4);
        const cleanedOne = await w("clean", { limit: 1 });
        assert.equal(cleanedOne.length, 1);
        assert.equal((await worker.getJobCounts("completed")).completed, 3);
        const cleanedRest = await w("clean");
        assert.equal(cleanedRest.length, 3);
        assert.equal((await worker.getJobCounts("completed")).completed, 0);
        assert.deepEqual([...cleanedA, ...cleanedOne, ...cleanedRest].sort(), [
          "c-c",
          "c-d",
          "c-e",
          "c-f",
          "c-g",
          "c-h",
        ]);
        // Grace applies to failed jobs too: nothing is old enough to go.
        assert.deepEqual(
          await w("clean", { grace: 3600000, state: "failed" }),
          [],
        );
        assert.equal((await worker.getJobCounts("failed")).failed, 3);
        // A positive grace that every failed job is older than, and a limit above their
        // number: all three go.
        const cleanedFailed = await w("clean", {
          grace: 10,
          limit: 20,
          state: "failed",
        });
        assert.deepEqual(cleanedFailed.sort(), ["f-c", "f-d", "f-e"]);
        assert.equal((await worker.getJobCounts("failed")).failed, 0);
        // Complete the active job, and let the next one's activation prove it is final,
        // so stopAndRemoveAllJobs below has one completed and one failed job to remove.
        // The retried jobs sit in the waiting list; clear it so that the worker's next
        // activation is the job added below.
        assert.equal(await w("drain"), true);
        await request(nr, $, "job", {
          ...sentinel,
          cmd: "complete",
          result: "last",
        });
        // Each activation proves the previous job final: f-g proves s-active, f-h proves
        // f-g, s-2 proves f-h, s-last proves s-2. They leave two failed and two completed
        // jobs for stopAndRemoveAllJobs.
        await finish("f-g", "fail");
        await finish("f-h", "fail");
        await finish("s-2", "complete");
        const lastJob = await addAndActivate("s-last");
        await w("add", { payload: "w-wait", jobopts: { jobId: "w-wait" } });
        assert.equal(await worker.getJobState("w-wait"), "waiting");
        assert.equal(await worker.getJobState("w-delayed"), "delayed");

        // stopAndRemoveAllJobs: schedulers, waiting jobs, completed and failed jobs go.
        // Two of each are seeded so that the exact ids can be compared.
        for (const schedulerId of ["w-sched-1", "w-sched-2"]) {
          await w("upsertJobScheduler", {
            schedulerId,
            repeat: { pattern: "0 0 1 1 *", startDate: base },
            template: { name: "w-tpl" },
          });
        }
        assert.equal(await worker.getJobSchedulersCount(), 2);
        const stopped = await w("stopAndRemoveAllJobs");
        assert.deepEqual(stopped.removedSchedulers.sort(), [
          "w-sched-1",
          "w-sched-2",
        ]);
        assert.deepEqual(stopped.cleaned.completed.sort(), ["s-2", "s-active"]);
        assert.deepEqual(stopped.cleaned.failed.sort(), ["f-g", "f-h"]);
        assert.deepEqual(stopped.cleaned.delayed, []);
        assert.deepEqual(stopped.cleaned.wait, []);
        assert.equal(await worker.getJobSchedulersCount(), 0);
        // Only the active job is left.
        const left = await worker.getJobCounts();
        assert.equal(left.active, 1);
        assert.deepEqual(
          Object.entries(left).filter(
            ([state, n]) => n > 0 && state !== "active",
          ),
          [],
        );
        // The active job is not claimed to be removable.
        assert.equal(await worker.getJobState("s-last"), "active");

        // retryJobs with NO options retries failed jobs (BullMQ's default state) and leaves
        // completed ones alone. Each activation proves the previous job final.
        await request(nr, $, "job", {
          ...lastJob,
          cmd: "complete",
          result: "last",
        });
        await finish("f-z", "fail");
        await finish("c-z", "complete");
        await addAndActivate("s-final");
        assert.equal(await worker.getJobState("f-z"), "failed");
        assert.equal(await worker.getJobState("c-z"), "completed");
        assert.equal(await worker.getJobState("s-last"), "completed");
        assert.deepEqual(await w("retryJobs"), UNDEFINED);
        assert.equal(await worker.getJobState("f-z"), "waiting");
        assert.equal(await worker.getJobState("c-z"), "completed");
        assert.equal(await worker.getJobState("s-last"), "completed");

        assert.deepEqual(
          [...declared].filter((command) => !exercised.has(command)).sort(),
          [],
          "every msg.cmd in lib/commands.js must be exercised here",
        );
        assert.deepEqual(
          [...exercised].filter((command) => !declared.has(command)).sort(),
          [],
          "this test runs a command the dispatch switch no longer has",
        );
      } finally {
        await Promise.all([producer.close(), worker.close()]);
      }
    },
  );

  liveTest(
    adapter,
    "every bullmq job action runs against the live backend",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("actions");
      await nr.deploy(
        flow(
          queueNode(adapter, store, $("queue"), "actioncasts"),
          through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
          {
            id: $("run"),
            type: "bullmq run",
            queue: $("queue"),
            completionMode: "manual",
            ackTimeout: 300000,
            concurrency: 1,
            limiterMax: 100,
            limiterDuration: 1000,
            wires: [[$("active")]],
          },
          debug($("active")),
          through($, "job", { type: "bullmq job", action: "complete" }),
          {
            id: $("events"),
            type: "bullmq events",
            queue: $("queue"),
            // "delayed" exists only for the subscription probe below.
            events: "delayed,failed",
            wires: [[$("events-out")]],
          },
          debug($("events-out")),
        ),
      );
      // Delayed probes: the worker above never picks them up.
      await proveEventsLive($, nr, { delay: 600000 }, "delayed", {
        observer: await adapter.eventsObserver(store),
        queue: "actioncasts",
      });

      // The activation record that the last activate()/resume() returned.
      let lastActive;
      // The next activation of job `jobId`: an unexpected activation of another
      // job cannot supply the acknowledgement for this one.
      async function nextActive(jobId, ms) {
        lastActive = await nr.waitFor(
          "debug",
          (d) => d.id === $("active") && d.msg.bull.jobId === jobId,
          { ms, after: lastActive?.seq },
        );
        return lastActive.data.msg;
      }

      async function activate(payload, jobopts = {}) {
        const added = await request(nr, $, "cmd", {
          cmd: "add",
          payload,
          jobopts,
        });
        return await nextActive(added.payload.id);
      }

      // Every action actually sent is recorded here, and the set is compared
      // against the node's own switch at the end. Without that link the
      // coverage claim is by inspection: a new action could be "covered" by
      // appending it to the expected list and never running it.
      const exercised = new Set();

      // The action runs and the node answers with a message.
      function runAndReceive(active, action, fields = {}) {
        exercised.add(action);
        return request(nr, $, "job", { ...active, cmd: action, ...fields });
      }

      // The action sends nothing on: its effect is observed elsewhere.
      async function send(active, action, fields = {}) {
        exercised.add(action);
        await nr.send($("job-in"), { ...active, cmd: action, ...fields });
      }

      let active = await activate("non-settling actions", {
        deduplication: { id: "action-dedup" },
      });
      for (const [action, fields] of [
        ["progress", { progress: 25 }],
        ["removeDeduplicationKey", {}],
        ["getChildrenValues", {}],
        ["getFailedChildrenValues", {}],
        ["removeUnprocessedChildren", {}],
        ["updateData", { jobData: { payload: "updated" } }],
      ]) {
        active = await runAndReceive(active, action, fields);
      }
      await runAndReceive(active, "complete", { result: "done" });

      for (const action of ["fail", "failUnrecoverable"]) {
        active = await activate(action, { removeOnFail: false });
        await send(active, action, { error: `${action} action proof` });
        const failed = await nr.waitFor(
          "debug",
          (d) =>
            d.id === $("events-out") &&
            d.msg.topic === "failed" &&
            d.msg.payload.failedReason.includes(`${action} action proof`),
        );
        assert.match(failed.data.msg.payload.failedReason, /action proof/);
      }

      for (const [action, fields] of [
        ["rateLimit", { duration: 50 }],
        ["moveToWait", {}],
        ["moveToDelayed", { delay: 50 }],
      ]) {
        active = await activate(action);
        if (action === "moveToWait" || action === "moveToDelayed") {
          await runAndReceive(active, action, fields);
        } else {
          await send(active, action, fields);
        }
        // The same job comes back with a new acknowledgement.
        const resumed = await nextActive(active.bull.jobId, 15000);
        assert.notEqual(resumed.bull.ackId, active.bull.ackId);
        await runAndReceive(resumed, "complete", { result: "resumed" });
      }

      active = await activate("cancel job", { removeOnFail: false });
      await runAndReceive(active, "cancelJob");
      active = await activate("cancel all", { removeOnFail: false });
      await runAndReceive(active, "cancelAllJobs");

      const source = fs.readFileSync(
        path.join(__dirname, "..", "bull-queue.js"),
        "utf8",
      );
      const actionSwitch = source.slice(
        source.indexOf("function BullJobNode"),
        source.indexOf("function BullEventsNode"),
      );
      const declared = [...actionSwitch.matchAll(/case "([a-zA-Z]+)":/g)].map(
        (match) => match[1],
      );
      assert.deepEqual(
        declared.filter((action) => !exercised.has(action)).sort(),
        [],
        "every bullmq job action must actually be sent by this test",
      );
      assert.deepEqual(
        [...exercised].filter((action) => !declared.includes(action)).sort(),
        [],
        "this test sends an action the bullmq job node no longer has",
      );
      assert.deepEqual(declared.sort(), [
        "cancelAllJobs",
        "cancelJob",
        "complete",
        "fail",
        "failUnrecoverable",
        "getChildrenValues",
        "getFailedChildrenValues",
        "moveToDelayed",
        "moveToWait",
        "progress",
        "rateLimit",
        "removeDeduplicationKey",
        "removeUnprocessedChildren",
        "updateData",
      ]);
    },
  );

  // The delayed half of examples/scheduled_notifications.json, end to end: a
  // per-user series of explicitly-timed notifications is enqueued in one
  // addBulk and every one of them reaches the worker. The example's own
  // function node does the ISO-8601-to-delay conversion here, so the shipped
  // example is what is under test rather than a re-implementation of it.
  liveTest(
    adapter,
    "a scheduled series of notifications reaches the worker",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("series");
      const example = readExampleFlow("examples/scheduled_notifications.json");
      const exampleQueue = example.find(
        (node) => node.id === "queue-scheduled-notifications",
      );
      await nr.deploy(
        flow(
          {
            ...exampleQueue,
            ...queueNode(adapter, store, $("queue"), exampleQueue.name),
          },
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
        ),
      );

      // The example's sample dates are in 2026 on purpose -- a real schedule
      // is weeks out. A test cannot wait weeks, so it sends its own schedule
      // in the same shape, which is exactly the msg.payload override the
      // example documents. Spread over a few hundred milliseconds so these
      // are genuinely delayed jobs promoted by BullMQ, not immediate ones.
      const base = Date.now() + 300;
      const at = (offsetMs) => new Date(base + offsetMs).toISOString();
      const schedule = [
        {
          userId: "user_A",
          jobs: [
            {
              time: at(0),
              message: {
                type: "welcome",
                title: "Welcome!",
                pointsAwarded: 100,
              },
            },
            {
              time: at(150),
              message: {
                type: "survey",
                title: "Quick Feedback",
                rewardCode: "THANKYOU",
              },
            },
            {
              time: at(300),
              message: {
                type: "promotion",
                title: "Flash Sale",
                discountPercentage: 25,
              },
            },
            {
              time: at(450),
              message: {
                type: "billing",
                title: "Invoice Ready",
                invoiceId: "INV-001",
                amountDue: 49.99,
              },
            },
            {
              time: at(600),
              message: {
                type: "summary",
                title: "Monthly Wrap-up",
                activeDays: 14,
              },
            },
          ],
        },
        {
          userId: "user_B",
          jobs: [
            {
              time: at(75),
              message: {
                type: "security",
                title: "New Login Detected",
                device: "Chrome / Windows",
              },
            },
            {
              time: at(225),
              message: {
                type: "trial_expiry",
                title: "Trial Ending Soon",
                daysLeft: 3,
              },
            },
            {
              time: at(375),
              message: {
                type: "reengage",
                title: "We Miss You",
                specialOffer: "SHIPFREE",
              },
            },
          ],
        },
      ];

      // Armed before the command: 30 s from the addBulk for all eight, as before.
      const [delivered, enqueued] = await Promise.all([
        collect(nr, $("run-out"), 8, {
          ms: 30000,
          after: nr.mark(),
        }),
        request(
          nr,
          $,
          "cmd",
          messageFromExampleFunction(example, "fn-notify-schedule", {
            payload: schedule,
          }),
        ),
      ]);
      assert.equal(
        enqueued.payload.length,
        8,
        "addBulk must enqueue every notification in the series",
      );

      const messages = delivered.map((rec) => rec.data.msg);

      // Every notification arrives intact, keyed by its own job so a
      // duplicate or a dropped one is visible rather than averaged away.
      const byType = new Map(
        messages.map((msg) => [msg.payload.message.type, msg.payload]),
      );
      assert.deepEqual(
        [...byType.keys()].sort(),
        [
          "billing",
          "promotion",
          "reengage",
          "security",
          "summary",
          "survey",
          "trial_expiry",
          "welcome",
        ],
        "each scheduled notification must be delivered exactly once",
      );
      assert.equal(byType.get("welcome").userId, "user_A");
      assert.equal(byType.get("security").userId, "user_B");
      // The message payload survives the round trip through the store, not
      // just its type: these are the fields a real notification carries.
      assert.equal(byType.get("welcome").message.pointsAwarded, 100);
      assert.equal(byType.get("promotion").message.discountPercentage, 25);
      assert.equal(byType.get("billing").message.amountDue, 49.99);
      assert.equal(byType.get("reengage").message.specialOffer, "SHIPFREE");

      // Delivered in scheduled order, which is the point of a delay: the
      // series was enqueued in user order, not time order.
      const arrivalOrder = messages.map((msg) => msg.payload.message.type);
      const scheduledOrder = schedule
        .flatMap((user) => user.jobs)
        .sort((a, b) => new Date(a.time) - new Date(b.time))
        .map((job) => job.message.type);
      assert.deepEqual(
        arrivalOrder,
        scheduledOrder,
        "delayed notifications must arrive in scheduled order",
      );

      // Re-sending the same schedule must not double-book anything: the
      // example derives a jobId per notification for exactly this reason.
      const again = await request(
        nr,
        $,
        "cmd",
        messageFromExampleFunction(example, "fn-notify-schedule", {
          payload: schedule,
        }),
      );
      assert.equal(again.payload.length, 8);
    },
  );

  // The cron half of the same example: a Job Scheduler whose template carries
  // the message, so every generated job arrives at the worker with it.
  liveTest(
    adapter,
    "a cron scheduler delivers repeating notifications",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("cron");
      const example = readExampleFlow("examples/scheduled_notifications.json");
      const exampleQueue = example.find(
        (node) => node.id === "queue-scheduled-notifications",
      );
      await nr.deploy(
        flow(
          {
            ...exampleQueue,
            // Its own queue, not the example's: the store is shared with the series test,
            // whose leftover jobs this worker would otherwise deliver.
            ...queueNode(
              adapter,
              store,
              $("queue"),
              `${exampleQueue.name}-cron`,
            ),
          },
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
        ),
      );

      // The example ships a daily 08:00 UTC pattern, which no test can wait
      // for. Only the cadence is overridden -- the scheduler id and the
      // message-bearing template still come from the example -- so what is
      // under test is the example's own payload, once per second.
      const scheduled = messageFromExampleFunction(
        example,
        "fn-notify-cron",
        {},
      );
      assert.equal(scheduled.cmd, "upsertJobScheduler");
      assert.equal(scheduled.repeat.tz, "UTC");
      scheduled.repeat = { pattern: "*/1 * * * * *", tz: "UTC" };

      // Armed before the upsert: 30 s from the command for both runs, as before.
      const [repeated, upserted] = await Promise.all([
        collect(nr, $("run-out"), 2, {
          ms: 30000,
          after: nr.mark(),
        }),
        request(nr, $, "cmd", scheduled),
      ]);
      assert.ok(upserted.payload, "upsertJobScheduler must return the job");

      const messages = repeated.map((rec) => rec.data.msg);
      assert.equal(messages.length, 2);
      for (const msg of messages) {
        assert.equal(msg.payload.message.type, "digest");
        assert.equal(msg.payload.message.title, "Your daily digest");
        assert.equal(msg.payload.userId, "user_A");
      }

      // Two jobs from one scheduler, not the same job twice.
      assert.notEqual(
        messages[0].bull.jobId,
        messages[1].bull.jobId,
        "each cron iteration must be its own job",
      );

      // The scheduler outlives a redeploy, so the example's own removal
      // command has to work.
      const listed = await request(nr, $, "cmd", { cmd: "getJobSchedulers" });
      assert.ok(
        listed.payload.some(
          (entry) =>
            entry.key === "daily-digest" || entry.id === "daily-digest",
        ),
        `the scheduler must be listed: ${JSON.stringify(listed.payload)}`,
      );
      await request(
        nr,
        $,
        "cmd",
        messageFromExampleFunction(example, "fn-notify-cron-remove", {}),
      );
      const afterRemoval = await request(nr, $, "cmd", {
        cmd: "getJobSchedulersCount",
      });
      assert.equal(afterRemoval.payload, 0);
    },
  );
}

// ---------------------------------------------------------------------------------------
// Repeated jobs: BullMQ Job Schedulers driven through `bullmq cmd` and run by `bullmq run`.
// Every case reads the store through a producer Queue (plain fields only) and asserts the
// delivered messages. Timing cases compare stored timestamps with values computed here; none
// waits for the wall clock. The queue of each test is its own, so no leftover job crosses over.
// ---------------------------------------------------------------------------------------

const DAY_MS = 86400000;

// A flow with a producer node, `runs` workers (all wired to one debug node `run-out`), a
// bullmq job node for manual acknowledgement, and a fence. `runs: []` is a producer only.
function schedulerFlow(
  adapter,
  store,
  $,
  queueName,
  { completionMode = "immediate", runs = ["run"], ownOutputs = false } = {},
) {
  return flow(
    queueNode(adapter, store, $("queue"), queueName),
    through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
    runs.map((name) => ({
      id: $(name),
      type: "bullmq run",
      queue: $("queue"),
      completionMode,
      ackTimeout: 300000,
      concurrency: 1,
      wires: [[$(ownOutputs ? `${name}-out` : "run-out")]],
    })),
    debug($("run-out")),
    ownOutputs ? runs.map((name) => debug($(`${name}-out`))) : [],
    through($, "job", { type: "bullmq job", action: "complete" }),
    fence($("fence")),
  );
}

// Runs `body` with a producer Queue on the test's own queue, and closes it.
async function withProducer(adapter, store, queueName, body) {
  const producer = adapter.inspectorQueue(queueName, store);
  producer.on("error", () => {});
  try {
    return await body(producer);
  } finally {
    await producer.close();
  }
}

// The plain fields of a delayed or waiting job; never the job itself.
const plainJob = (job) => ({
  id: job.id,
  name: job.name,
  data: JSON.parse(JSON.stringify(job.data)),
  delay: job.delay,
  timestamp: job.timestamp,
});
const delayedJobs = async (producer) =>
  (await producer.getDelayed()).map(plainJob);
const plain = (value) => JSON.parse(JSON.stringify(value));
// The scheduler record as the producer reads it, in the public reply shape.
const storedScheduler = async (producer, id) =>
  plain(serializeScheduler(await producer.getJobScheduler(id)));

// The cursor for a wait: taken after a fence drain, so no record of the deploy is counted.
async function cursorAfterFence(nr, $) {
  await logFence(nr, $("fence"));
  return nr.mark();
}

const TEMPLATE_PRIORITY = 3;

// Proves the exact deliveries since `from` (a cursor taken before the trigger): the ids in
// `expectedIds`, and nothing else. An unrelated probe job, delayed by `probeDelay` ms (past the
// time the next scheduler job would be due), closes the window: once the probe is delivered, a
// scheduler job that was due earlier would already have been. No timer.
async function assertDeliveries(nr, $, from, expectedIds, probeDelay = 0) {
  const [probe] = await Promise.all([
    nr.waitFor(
      "debug",
      (d) => d.id === $("run-out") && d.msg.payload === "idle probe",
      { after: from, ms: 20000 },
    ),
    request(nr, $, "cmd", {
      cmd: "add",
      payload: "idle probe",
      // The same priority as the scheduler jobs (the shared template's): the probe cannot
      // be claimed ahead of a scheduler job that is due.
      jobopts: {
        removeOnComplete: true,
        delay: probeDelay,
        priority: TEMPLATE_PRIORITY,
      },
    }),
  ]);
  const delivered = nr
    .history(from, probe.seq - 1)
    .filter((rec) => rec.kind === "debug" && rec.data.id === $("run-out"))
    .map((rec) => rec.data.msg.job.id);
  assert.deepEqual(delivered, expectedIds);
}

// What the store says about the series after its last delivery: nothing is pending.
async function assertNothingPending(producer) {
  const counts = await producer.getJobCounts(
    "delayed",
    "waiting",
    "prioritized",
  );
  assert.deepEqual(plain(counts), { delayed: 0, waiting: 0, prioritized: 0 });
}

// The first `hourUtc`:00 UTC strictly after `ts`.
function nextUtcHour(ts, hourUtc) {
  const day = Math.floor(ts / DAY_MS) * DAY_MS;
  const candidate = day + hourUtc * 3600000;
  return candidate > ts ? candidate : candidate + DAY_MS;
}

for (const adapter of ADAPTERS) {
  // The common template: a name, data and the options a delivered job must carry.
  const template = {
    name: "tick",
    data: { kind: "tick", device: "d-1" },
    opts: {
      priority: TEMPLATE_PRIORITY,
      attempts: 2,
      removeOnComplete: 7,
      removeOnFail: 9,
    },
  };

  // Case 1
  liveTest(
    adapter,
    "scheduler every delivers successive jobs with the template data, options and scheduler id",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("sched-every");
      const queueName = "sched-every";
      await withProducer(adapter, store, queueName, async (producer) => {
        await nr.deploy(schedulerFlow(adapter, store, $, queueName));
        const from = await cursorAfterFence(nr, $);
        const [records, upserted] = await Promise.all([
          collect(nr, $("run-out"), 3, { ms: 20000, after: from }),
          request(nr, $, "cmd", {
            cmd: "upsertJobScheduler",
            schedulerId: "every-1",
            repeat: { every: 500 },
            template,
          }),
        ]);
        assert.equal(upserted.payload.name, "tick");
        const messages = records.map((rec) => rec.data.msg);
        for (const msg of messages) {
          assert.equal(msg.job.name, "tick");
          assert.deepEqual(plain(msg.job.data), template.data);
          assert.deepEqual(plain(msg.payload), template.data);
          assert.equal(msg.job.opts.priority, 3);
          assert.equal(msg.job.opts.attempts, 2);
          assert.equal(msg.job.opts.removeOnComplete, 7);
          assert.equal(msg.job.opts.removeOnFail, 9);
          assert.equal(msg.bull.jobId, msg.job.id);
          assert.ok(msg.job.id.startsWith("repeat:every-1:"), msg.job.id);
        }
        assert.equal(new Set(messages.map((msg) => msg.job.id)).size, 3);
        assert.deepEqual(
          messages.map((msg) => msg.job.opts.repeat.count),
          [1, 2, 3],
        );

        const scheduler = plain(await producer.getJobScheduler("every-1"));
        assert.equal(scheduler.key, "every-1");
        assert.equal(scheduler.name, "tick");
        assert.equal(scheduler.every, 500);
        assert.deepEqual(scheduler.template.data, template.data);
        assert.deepEqual(scheduler.template.opts, template.opts);
        assert.equal(await producer.getJobSchedulersCount(), 1);
        // The job of the stored next run exists. While it is still delayed, its stored delay is
        // what the store computed; a job already promoted to waiting stores delay 0, so then
        // only its id and name are checked.
        const next = scheduler.next;
        const nextJob = plainJob(
          await producer.getJob(`repeat:every-1:${next}`),
        );
        assert.equal(nextJob.name, "tick");
        if (nextJob.delay > 0) {
          assert.ok(
            Math.abs(nextJob.delay - (next - nextJob.timestamp)) < 100,
            `delay ${nextJob.delay} for next ${next} created at ${nextJob.timestamp}`,
          );
        }

        const removed = await request(nr, $, "cmd", {
          cmd: "removeJobScheduler",
          schedulerId: "every-1",
        });
        assert.equal(removed.payload, true);
      });
    },
  );

  // Case 2
  liveTest(
    adapter,
    "scheduler limit stops after N runs and iterationCount matches",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("sched-limit");
      const queueName = "sched-limit";
      await withProducer(adapter, store, queueName, async (producer) => {
        await nr.deploy(schedulerFlow(adapter, store, $, queueName));
        const from = await cursorAfterFence(nr, $);
        const [records] = await Promise.all([
          collect(nr, $("run-out"), 3, { ms: 20000, after: from }),
          request(nr, $, "cmd", {
            cmd: "upsertJobScheduler",
            schedulerId: "limit-1",
            repeat: { every: 500, limit: 3 },
            template,
          }),
        ]);
        assert.deepEqual(
          records.map((rec) => rec.data.msg.job.opts.repeat.count),
          [1, 2, 3],
        );
        // The third job's start found the limit reached, so it created no fourth.
        const scheduler = await storedScheduler(producer, "limit-1");
        assert.equal(scheduler.iterationCount, 3);
        assert.equal(scheduler.limit, 3);
        assert.equal(scheduler.every, 500);
        await assertNothingPending(producer);
        // A fourth job would be due 500 ms after the third: the probe runs 1500 ms later.
        await assertDeliveries(
          nr,
          $,
          from,
          records.map((rec) => rec.data.msg.job.id),
          1500,
        );
      });
    },
  );

  // Case 3
  fullTest(
    adapter,
    "scheduler endDate stops the series",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("sched-end");
      const queueName = "sched-end";
      await withProducer(adapter, store, queueName, async (producer) => {
        await nr.deploy(schedulerFlow(adapter, store, $, queueName));
        // every 2000 from S, endDate S+5000. A series stops at the first job that starts after
        // endDate: it schedules none. How many jobs that takes depends on how late each one
        // starts, so the test checks the rule, not a count. Each job creates its successor
        // before it is delivered, so the store shows the end: nothing pending after a delivery.
        const from = await cursorAfterFence(nr, $);
        const startDate = Date.now() + 3000;
        const endDate = startDate + 5000;
        const records = [];
        const untilEnd = async () => {
          for (;;) {
            const rec = await nr.waitFor(
              "debug",
              (d) => d.id === $("run-out"),
              { after: records.at(-1)?.seq ?? from, ms: 40000 },
            );
            records.push(rec);
            // Stop when no job is pending and every job the scheduler made has been delivered.
            // Each job makes its successor before delivery, so an undelivered or running job
            // keeps made above the record count. Active is not counted: the last job may still
            // be completing after its message, and nothing follows to wake the loop.
            const counts = await producer.getJobCounts(
              "delayed",
              "waiting",
              "prioritized",
            );
            const pending =
              counts.delayed + counts.waiting + counts.prioritized;
            const made = (await storedScheduler(producer, "end-1"))
              ?.iterationCount;
            if (pending === 0 && made === records.length) {
              return;
            }
          }
        };
        const [, upserted] = await Promise.all([
          untilEnd(),
          request(nr, $, "cmd", {
            cmd: "upsertJobScheduler",
            schedulerId: "end-1",
            repeat: { every: 2000, startDate, endDate },
            template,
          }),
        ]);
        // The first job is the one the store scheduled; startDate was still ahead.
        const first = Number(upserted.payload.id.split(":").at(-1));
        assert.equal(first, startDate);
        const jobs = records.map((rec) => rec.data.msg.job);
        const ids = jobs.map((job) => job.id);
        assert.equal(new Set(ids).size, ids.length);
        assert.ok(ids.length >= 2, `${ids.length} deliveries`);
        assert.equal(ids[0], `repeat:end-1:${first}`);
        // Every job but the last created a successor, so it started by endDate; the last
        // created none, and the end date has passed.
        assert.ok(jobs.slice(0, -1).every((job) => job.processedOn <= endDate));
        assert.ok(Date.now() > endDate);
        const scheduler = await storedScheduler(producer, "end-1");
        assert.equal(scheduler.endDate, endDate);
        assert.equal(scheduler.startDate, startDate);
        assert.equal(scheduler.iterationCount, ids.length);
        await assertNothingPending(producer);
        // A further job would be due within three intervals of the last (a late start adds a
        // slot and the offset on PostgreSQL): the probe runs 6500 ms later.
        await assertDeliveries(nr, $, from, ids, 6500);
      });
    },
  );

  // Case 4
  fullTest(
    adapter,
    "scheduler future startDate holds the first job",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("sched-start");
      const queueName = "sched-start";
      await withProducer(adapter, store, queueName, async (producer) => {
        await nr.deploy(schedulerFlow(adapter, store, $, queueName));
        const from = await cursorAfterFence(nr, $);
        const startDate = new Date(Date.now() + 3600000).toISOString();
        const start = Date.parse(startDate);
        await request(nr, $, "cmd", {
          cmd: "upsertJobScheduler",
          schedulerId: "start-1",
          repeat: { every: 1000, startDate },
          template,
        });
        // The first job sits in the delayed set for exactly startDate.
        const delayed = await delayedJobs(producer);
        assert.deepEqual(
          delayed.map((job) => [job.id, job.name]),
          [[`repeat:start-1:${start}`, "tick"]],
        );
        // The delay is computed on the store's clock and the timestamp on ours: allow 100 ms.
        assert.ok(
          Math.abs(delayed[0].delay - (start - delayed[0].timestamp)) < 100,
          `delay ${delayed[0].delay}`,
        );
        const scheduler = await storedScheduler(producer, "start-1");
        assert.equal(scheduler.startDate, start);
        assert.equal(scheduler.next, start);
        assert.equal((await producer.getJobCounts("waiting")).waiting, 0);
        // Nothing is due for an hour: from before the upsert, no delivery at all.
        await assertDeliveries(nr, $, from, []);
      });
    },
  );

  // Case 5
  fullTest(
    adapter,
    "scheduler immediately runs the first job at once",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("sched-now");
      const queueName = "sched-now";
      await withProducer(adapter, store, queueName, async (producer) => {
        await nr.deploy(schedulerFlow(adapter, store, $, queueName));
        const from = await cursorAfterFence(nr, $);
        // The pattern's ordinary run is 12 hours away from now, whatever the date: only
        // `immediately` explains a delivery within the wait.
        const hour = (new Date().getUTCHours() + 12) % 24;
        const before = Date.now();
        const [[record]] = await Promise.all([
          collect(nr, $("run-out"), 1, { ms: 20000, after: from }),
          request(nr, $, "cmd", {
            cmd: "upsertJobScheduler",
            schedulerId: "now-1",
            repeat: {
              pattern: `0 ${hour} * * *`,
              tz: "UTC",
              immediately: true,
            },
            template,
          }),
        ]);
        const { job } = record.data.msg;
        assert.equal(job.name, "tick");
        assert.ok(job.id.startsWith("repeat:now-1:"), job.id);
        const created = Number(job.id.split(":").at(-1));
        assert.ok(
          created < nextUtcHour(before, hour),
          "ran before the ordinary slot",
        );
        // The next job follows the pattern.
        const scheduler = await storedScheduler(producer, "now-1");
        assert.equal(scheduler.pattern, `0 ${hour} * * *`);
        assert.equal(scheduler.tz, "UTC");
        const next = scheduler.next;
        assert.ok(
          [nextUtcHour(before, hour), nextUtcHour(Date.now(), hour)].includes(
            next,
          ),
          `next ${new Date(next).toISOString()}`,
        );
        assert.deepEqual(
          (await delayedJobs(producer)).map((pending) => pending.id),
          [`repeat:now-1:${next}`],
        );
      });
    },
  );

  // Case 6
  fullTest(
    adapter,
    "scheduler pattern with tz and every with offset give the expected next timestamp",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("sched-next");
      const queueName = "sched-next";
      await withProducer(adapter, store, queueName, async (producer) => {
        // A producer only: every job stays delayed, so the store holds each next timestamp.
        await nr.deploy(
          schedulerFlow(adapter, store, $, queueName, { runs: [] }),
        );
        const pattern = "0 9 * * *";
        const upsert = (schedulerId, repeat) =>
          request(nr, $, "cmd", {
            cmd: "upsertJobScheduler",
            schedulerId,
            repeat,
            template,
          });
        // The time bounds of the upserts: a cron boundary may fall between them.
        const before = Date.now();
        await upsert("next-utc", { pattern, tz: "UTC" });
        await upsert("next-tokyo", { pattern, tz: "Asia/Tokyo" });
        // offset applies to every only: with a pattern the stored offset stays 0.
        await upsert("next-pattern-offset", {
          pattern,
          tz: "Asia/Tokyo",
          offset: 5000,
        });
        await upsert("next-offset", { every: 10000, offset: 3000 });
        const after = Date.now();

        const scheduler = (id) => storedScheduler(producer, id);
        const oneOf = (hour) => [
          nextUtcHour(before, hour),
          nextUtcHour(after, hour),
        ];
        // 09:00 UTC, and 09:00 in Tokyo (UTC+9, no daylight saving) is 00:00 UTC.
        const utc = await scheduler("next-utc");
        assert.equal(utc.tz, "UTC");
        assert.ok(oneOf(9).includes(utc.next), `utc next ${utc.next}`);
        const tokyo = await scheduler("next-tokyo");
        assert.equal(tokyo.tz, "Asia/Tokyo");
        assert.ok(oneOf(0).includes(tokyo.next), `tokyo next ${tokyo.next}`);
        const ignored = await scheduler("next-pattern-offset");
        assert.ok(oneOf(0).includes(ignored.next), `next ${ignored.next}`);
        assert.equal(ignored.offset, 0);
        // every with offset: a slot of 10 s plus 3 s, one interval ahead at most.
        const shifted = await scheduler("next-offset");
        assert.equal(shifted.every, 10000);
        assert.equal(shifted.offset, 3000);
        assert.equal(shifted.next % 10000, 3000);
        assert.ok(shifted.next > before - 1, "next is not in the past");
        assert.ok(shifted.next <= after + 10000, "next is one slot away");
        // The enqueued jobs: each at its stored next, delayed by what the store computed. The
        // pattern job with an offset is due at the cron slot itself, not five seconds later.
        // A slot reached during the insert is stored ready with delay 0, so the delay is
        // checked only while the job is still delayed.
        for (const [id, next] of [
          ["next-offset", shifted.next],
          ["next-pattern-offset", ignored.next],
        ]) {
          const job = await producer.getJob(`repeat:${id}:${next}`);
          assert.ok(job !== undefined, `the ${id} job is in the store`);
          if (job.delay > 0) {
            assert.ok(
              Math.abs(job.delay - (next - job.timestamp)) < 100,
              `${id} delay ${job.delay} for next ${next}`,
            );
          }
        }
      });
    },
  );

  // Case 7
  liveTest(
    adapter,
    "scheduler upsert of an existing id changes every and the template without a duplicate",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("sched-upsert");
      const queueName = "sched-upsert";
      await withProducer(adapter, store, queueName, async (producer) => {
        await nr.deploy(schedulerFlow(adapter, store, $, queueName));
        await nr.waitFor("status", statusIs($("run"), "connected"));
        // An hour boundary: BullMQ stores offset 0, and the second upsert keeps it. Any other
        // startDate leaves an offset of up to an hour, which a slow start would add to job 2.
        const startDate = Math.ceil((Date.now() + 60000) / 3600000) * 3600000;
        await request(nr, $, "cmd", {
          cmd: "upsertJobScheduler",
          schedulerId: "up-1",
          repeat: { every: 3600000, startDate },
          template: {
            name: "v1",
            data: { v: 1 },
            opts: { priority: 5 },
          },
        });
        const firstId = `repeat:up-1:${startDate}`;
        assert.equal((await storedScheduler(producer, "up-1")).offset, 0);
        assert.deepEqual(
          (await delayedJobs(producer)).map((job) => job.id),
          [firstId],
        );

        // Same id, a new interval and a new template. Armed before the upsert.
        const from = await cursorAfterFence(nr, $);
        const [records] = await Promise.all([
          collect(nr, $("run-out"), 2, { ms: 20000, after: from }),
          request(nr, $, "cmd", {
            cmd: "upsertJobScheduler",
            schedulerId: "up-1",
            repeat: { every: 500, limit: 2 },
            template: { name: "v2", data: { v: 2 } },
          }),
        ]);
        for (const { data } of records) {
          assert.equal(data.msg.job.name, "v2");
          assert.deepEqual(plain(data.msg.payload), { v: 2 });
          assert.equal(asJson(data.msg.job.opts).priority, undefined);
        }
        // Two distinct, consecutive iterations of the new scheduler.
        const jobs = records.map((rec) => rec.data.msg.job);
        assert.notEqual(jobs[0].id, jobs[1].id);
        assert.ok(jobs.every((job) => job.id.startsWith("repeat:up-1:")));
        assert.equal(jobs[1].opts.repeat.count, jobs[0].opts.repeat.count + 1);
        assert.ok(
          Number(jobs[1].id.split(":").at(-1)) >
            Number(jobs[0].id.split(":").at(-1)),
        );
        assert.ok(
          (await storedScheduler(producer, "up-1")).iterationCount >=
            jobs[1].opts.repeat.count,
        );
        // One scheduler, with the new interval and template; the first job is gone.
        assert.equal(await producer.getJobSchedulersCount(), 1);
        const scheduler = plain(await producer.getJobScheduler("up-1"));
        assert.equal(scheduler.every, 500);
        assert.equal(scheduler.limit, 2);
        assert.equal(scheduler.name, "v2");
        assert.deepEqual(scheduler.template.data, { v: 2 });
        await assertJobGone(producer, firstId);
        // The series ended at its limit: exactly the two v2 jobs were delivered since before
        // the upsert, and nothing is delayed, waiting or prioritized, so the upsert made no
        // extra job. A third would be due within three intervals: the probe runs 2000 ms later.
        await assertDeliveries(
          nr,
          $,
          from,
          jobs.map((job) => job.id),
          2000,
        );
        await assertNothingPending(producer);
        await request(nr, $, "cmd", {
          cmd: "removeJobScheduler",
          schedulerId: "up-1",
        });
      });
    },
  );

  // Case 8
  liveTest(
    adapter,
    "scheduler removeJobScheduler removes the delayed job and stops deliveries",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("sched-remove");
      const queueName = "sched-remove";
      await withProducer(adapter, store, queueName, async (producer) => {
        await nr.deploy(schedulerFlow(adapter, store, $, queueName));
        // The first job runs at S. The second is 4 s later, so it is still delayed when the
        // scheduler is removed right after the first delivery (4 s of margin).
        const from = await cursorAfterFence(nr, $);
        const startDate = Date.now() + 3000;
        const [[firstRun], upserted] = await Promise.all([
          collect(nr, $("run-out"), 1, { ms: 20000, after: from }),
          request(nr, $, "cmd", {
            cmd: "upsertJobScheduler",
            schedulerId: "rm-1",
            repeat: { every: 4000, startDate },
            template,
          }),
        ]);
        const first = Number(upserted.payload.id.split(":").at(-1));
        assert.equal(first, startDate);
        const nextId = `repeat:rm-1:${first + 4000}`;
        assert.deepEqual(
          (await delayedJobs(producer)).map((job) => job.id),
          [nextId],
        );

        const removed = await request(nr, $, "cmd", {
          cmd: "removeJobScheduler",
          schedulerId: "rm-1",
        });
        assert.equal(removed.payload, true);
        assert.equal(await producer.getJobSchedulersCount(), 0);
        assert.ok((await producer.getJobScheduler("rm-1")) === undefined);
        await assertJobGone(producer, nextId);
        assert.deepEqual(await delayedJobs(producer), []);
        // The removed job would have been due 4000 ms after the first: the probe runs 5000 ms later.
        await assertDeliveries(nr, $, from, [firstRun.data.msg.job.id], 5000);
      });
    },
  );

  // Case 9
  fullTest(
    adapter,
    "scheduler a failing iteration with attempts exhausted does not stop the series",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("sched-fail");
      const queueName = "sched-fail";
      await withProducer(adapter, store, queueName, async (producer) => {
        await nr.deploy(
          schedulerFlow(adapter, store, $, queueName, {
            completionMode: "manual",
          }),
        );
        const from = await cursorAfterFence(nr, $);
        const [first] = await Promise.all([
          nextFrom(nr, $("run-out"), { seq: from }),
          request(nr, $, "cmd", {
            cmd: "upsertJobScheduler",
            schedulerId: "fail-1",
            repeat: { every: 500, limit: 3 },
            template: {
              name: "tick",
              data: { n: 1 },
              opts: {
                attempts: 1,
                removeOnFail: false,
                removeOnComplete: false,
              },
            },
          }),
        ]);
        // The first iteration fails for good; the second and third must still arrive, so the
        // scheduler makes a job after the failed one.
        const [second] = await Promise.all([
          nextFrom(nr, $("run-out"), first),
          nr.send($("job-in"), {
            ...first.data.msg,
            cmd: "fail",
            error: "iteration failed",
          }),
        ]);
        const [third] = await Promise.all([
          nextFrom(nr, $("run-out"), second),
          request(nr, $, "job", {
            ...second.data.msg,
            cmd: "complete",
            result: "second done",
          }),
        ]);
        const ids = [first, second, third].map((rec) => rec.data.msg.job.id);
        assert.equal(new Set(ids).size, 3);
        // The probe's activation proves the third iteration is final (concurrency 1).
        const [probe] = await Promise.all([
          nextFrom(nr, $("run-out"), third),
          request(nr, $, "job", {
            ...third.data.msg,
            cmd: "complete",
            result: "third done",
          }),
          request(nr, $, "cmd", { cmd: "add", payload: "settled probe" }),
        ]);
        const failed = await producer.getJob(ids[0]);
        assert.equal(await failed.getState(), "failed");
        assert.equal(failed.failedReason, "iteration failed");
        for (const id of ids.slice(1)) {
          const done = await producer.getJob(id);
          assert.equal(await done.getState(), "completed", id);
        }
        assert.equal(
          (await storedScheduler(producer, "fail-1")).iterationCount,
          3,
        );
        await request(nr, $, "job", {
          ...probe.data.msg,
          cmd: "complete",
          result: "probe done",
        });
      });
    },
  );

  // Case 10
  fullTest(
    adapter,
    "scheduler manual acknowledgement settles each iteration through bullmq job",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("sched-manual");
      const queueName = "sched-manual";
      await withProducer(adapter, store, queueName, async (producer) => {
        await nr.deploy(
          schedulerFlow(adapter, store, $, queueName, {
            completionMode: "manual",
          }),
        );
        const from = await cursorAfterFence(nr, $);
        const [first] = await Promise.all([
          nextFrom(nr, $("run-out"), { seq: from }),
          request(nr, $, "cmd", {
            cmd: "upsertJobScheduler",
            schedulerId: "manual-1",
            repeat: { every: 500, limit: 3 },
            template: {
              name: "tick",
              data: { n: 1 },
              opts: { removeOnComplete: false },
            },
          }),
        ]);
        const activations = [first];
        for (const n of [1, 2]) {
          // Concurrency 1: the next activation arrives only after this one is settled.
          const [next] = await Promise.all([
            nextFrom(nr, $("run-out"), activations.at(-1)),
            request(nr, $, "job", {
              ...activations.at(-1).data.msg,
              cmd: "complete",
              result: `done-${n}`,
            }),
          ]);
          activations.push(next);
        }
        const [probe] = await Promise.all([
          nextFrom(nr, $("run-out"), activations.at(-1)),
          request(nr, $, "job", {
            ...activations.at(-1).data.msg,
            cmd: "complete",
            result: "done-3",
          }),
          request(nr, $, "cmd", { cmd: "add", payload: "settled probe" }),
        ]);
        const ids = activations.map((rec) => rec.data.msg.job.id);
        assert.equal(new Set(ids).size, 3);
        for (const [index, id] of ids.entries()) {
          const job = await producer.getJob(id);
          assert.equal(await job.getState(), "completed", id);
          assert.equal(job.returnvalue, `done-${index + 1}`);
        }
        assert.equal(
          (await storedScheduler(producer, "manual-1")).iterationCount,
          3,
        );
        await request(nr, $, "job", {
          ...probe.data.msg,
          cmd: "complete",
          result: "probe done",
        });
      });
    },
  );

  // Case 11
  fullTest(
    adapter,
    "scheduler survives a redeploy and a Node-RED restart, and a re-upsert adds no duplicate",
    { timeout: 120000 },
    async ({ store }) => {
      const $ = scope("sched-keep");
      const queueName = "sched-keep";
      await withProducer(adapter, store, queueName, async (producer) => {
        const producerFlow = () =>
          schedulerFlow(adapter, store, $, queueName, { runs: [] });
        const startDate = Date.now() + 3600000;
        const heldId = `repeat:keep-1:${startDate}`;
        // The first Node-RED process creates the schedulers and is then closed (SIGTERM, which
        // closes every node); a second, fresh process runs them. Neither is the shared child.
        const creator = await startNodeRed();
        let closed = false;
        try {
          await creator.deploy(producerFlow());
          const upsertHeld = () =>
            request(creator, $, "cmd", {
              cmd: "upsertJobScheduler",
              schedulerId: "keep-1",
              repeat: { every: 3600000, startDate },
              template,
            });
          await upsertHeld();

          // A redeploy replaces every node; the store keeps the scheduler and its job.
          await creator.deploy(producerFlow());
          assert.equal(await producer.getJobSchedulersCount(), 1);
          assert.deepEqual(
            (await delayedJobs(producer)).map((job) => job.id),
            [heldId],
          );
          // The same upsert after the redeploy replaces the job instead of adding one.
          await upsertHeld();
          assert.equal(await producer.getJobSchedulersCount(), 1);
          assert.deepEqual(
            (await delayedJobs(producer)).map((job) => job.id),
            [heldId],
          );

          // A series created while no worker runs waits in the store.
          await request(creator, $, "cmd", {
            cmd: "upsertJobScheduler",
            schedulerId: "keep-2",
            repeat: { every: 500, limit: 3 },
            template,
          });
          await creator.stop();
          closed = true;
        } finally {
          if (!closed) {
            await creator.stop();
          }
        }

        // The close of the first process left both schedulers and their jobs in the store.
        assert.equal(await producer.getJobSchedulersCount(), 2);
        assert.deepEqual(
          (await delayedJobs(producer)).map((job) => job.id),
          [heldId],
        );
        assert.equal(
          (await storedScheduler(producer, "keep-2")).iterationCount,
          1,
        );
        const waiting = await producer.getJobCounts("waiting", "prioritized");
        assert.equal(waiting.waiting + waiting.prioritized, 1);

        // A fresh process delivers the series from the start.
        const restarted = await startNodeRed();
        try {
          await restarted.deploy(schedulerFlow(adapter, store, $, queueName));
          const records = await collect(restarted, $("run-out"), 3, {
            ms: 30000,
          });
          assert.deepEqual(
            records.map((rec) => rec.data.msg.job.opts.repeat.count),
            [1, 2, 3],
          );
          for (const { data } of records) {
            assert.ok(data.msg.job.id.startsWith("repeat:keep-2:"));
            assert.deepEqual(plain(data.msg.payload), template.data);
          }
        } finally {
          await restarted.stop();
        }
        assert.equal(await producer.getJobSchedulersCount(), 2);
        assert.equal(
          (await storedScheduler(producer, "keep-2")).iterationCount,
          3,
        );
        assert.deepEqual(
          (await delayedJobs(producer)).map((job) => job.id),
          [heldId],
        );
      });
    },
  );

  // Case 12
  fullTest(
    adapter,
    "scheduler pause holds the series and resume delivers it",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("sched-pause");
      const queueName = "sched-pause";
      await withProducer(adapter, store, queueName, async (producer) => {
        await nr.deploy(schedulerFlow(adapter, store, $, queueName));
        await request(nr, $, "cmd", { cmd: "pause" });
        await request(nr, $, "cmd", {
          cmd: "upsertJobScheduler",
          schedulerId: "pause-1",
          repeat: { every: 500, limit: 2 },
          template,
        });
        assert.equal(
          (await request(nr, $, "cmd", { cmd: "isPaused" })).payload,
          true,
        );
        // The first job (prioritized by the template) is created and held; no second one exists
        // before it starts.
        const held = await producer.getJobs([
          "paused",
          "waiting",
          "prioritized",
        ]);
        assert.deepEqual(
          held.map((job) => job.id.startsWith("repeat:pause-1:")),
          [true],
        );
        assert.equal(
          (await storedScheduler(producer, "pause-1")).iterationCount,
          1,
        );
        const fenced = await logFence(nr, $("fence"));
        assert.deepEqual(
          nr
            .history(0, fenced)
            .filter(
              (rec) => rec.kind === "debug" && rec.data.id === $("run-out"),
            ),
          [],
        );

        const from = nr.mark();
        const [records] = await Promise.all([
          collect(nr, $("run-out"), 2, { ms: 20000, after: from }),
          request(nr, $, "cmd", { cmd: "resume" }),
        ]);
        assert.deepEqual(
          records.map((rec) => rec.data.msg.job.opts.repeat.count),
          [1, 2],
        );
        assert.equal(
          (await storedScheduler(producer, "pause-1")).iterationCount,
          2,
        );
      });
    },
  );

  // Case 13
  fullTest(
    adapter,
    "scheduler with two bullmq run nodes on one queue processes each iteration once",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("sched-two");
      const queueName = "sched-two";
      await withProducer(adapter, store, queueName, async (producer) => {
        // Two manual workers with concurrency 1, each with its own debug output.
        await nr.deploy(
          schedulerFlow(adapter, store, $, queueName, {
            completionMode: "manual",
            runs: ["run", "run2"],
            ownOutputs: true,
          }),
        );
        await Promise.all(
          ["run", "run2"].map((name) =>
            nr.waitFor("status", statusIs($(name), "connected")),
          ),
        );
        const outs = [$("run-out"), $("run2-out")];
        const activation = (after) =>
          nr.waitFor("debug", (d) => outs.includes(d.id), {
            after,
            ms: 20000,
          });
        const settle = (rec) =>
          request(nr, $, "job", {
            ...rec.data.msg,
            cmd: "complete",
            result: "done",
          });

        const from = await cursorAfterFence(nr, $);
        const [first] = await Promise.all([
          activation(from),
          request(nr, $, "cmd", {
            cmd: "upsertJobScheduler",
            schedulerId: "two-1",
            repeat: { every: 500, limit: 6 },
            template,
          }),
        ]);
        // The first worker holds its job unsettled, so the next iteration must go to the
        // other worker: it is live.
        const second = await activation(first.seq);
        assert.deepEqual(
          [first, second].map((rec) => rec.data.id).sort(),
          [...outs].sort(),
        );
        // Settle the oldest held job, take the next activation, and so on: six in all.
        const records = [first, second];
        const held = [first, second];
        while (records.length < 6) {
          const [next] = await Promise.all([
            activation(records.at(-1).seq),
            settle(held.shift()),
          ]);
          records.push(next);
          held.push(next);
        }
        await Promise.all(held.map(settle));

        const ids = records.map((rec) => rec.data.msg.job.id);
        assert.equal(new Set(ids).size, 6, ids.join(" "));
        // Two workers may publish out of slot order, so only the set of ids is checked: six
        // distinct iterations of the one scheduler.
        const prefix = ids[0].slice(0, ids[0].lastIndexOf(":") + 1);
        assert.ok(
          ids.every((id) => id.startsWith(prefix)),
          ids.join(" "),
        );
        // Two probe jobs close the window. Each worker holds one unsettled (concurrency 1), so
        // both are delivered only when both workers have finished their last scheduler job:
        // the store transitions are done, and a seventh scheduler job, delivered or not, would
        // show in the counts below.
        const isProbe = (d) =>
          outs.includes(d.id) && typeof d.msg.payload === "string";
        const probeFrom = nr.mark();
        const probes = nr.waitFor("debug", isProbe, {
          after: probeFrom,
          ms: 20000,
          sequence: [isProbe],
        });
        await Promise.all([
          probes,
          ...["probe-a", "probe-b"].map((name) =>
            request(nr, $, "cmd", {
              cmd: "add",
              payload: name,
              jobopts: { priority: TEMPLATE_PRIORITY },
            }),
          ),
        ]);
        const counts = await producer.getJobCounts(
          "active",
          "completed",
          "failed",
          "waiting",
          "prioritized",
          "delayed",
        );
        assert.deepEqual(plain(counts), {
          active: 2,
          completed: 6,
          failed: 0,
          waiting: 0,
          prioritized: 0,
          delayed: 0,
        });
        const probeRecords = nr
          .history(probeFrom)
          .filter((rec) => rec.kind === "debug" && isProbe(rec.data));
        await Promise.all(probeRecords.map(settle));
        // Nothing beyond the six scheduler jobs was delivered to either worker.
        const end = await logFence(nr, $("fence"));
        assert.equal(
          nr
            .history(from, end)
            .filter(
              (rec) =>
                rec.kind === "debug" &&
                outs.includes(rec.data.id) &&
                typeof rec.data.msg.payload !== "string",
            ).length,
          6,
        );
        assert.equal(
          (await storedScheduler(producer, "two-1")).iterationCount,
          6,
        );
      });
    },
  );

  // Case 14
  liveTest(
    adapter,
    "scheduler rejects a missing id, Bull v4 fields, pattern with every and a bad cron string",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("sched-error");
      const queueName = "sched-error";
      await withProducer(adapter, store, queueName, async (producer) => {
        await nr.deploy(
          schedulerFlow(adapter, store, $, queueName, { runs: [] }),
        );
        const upsert = (fields) =>
          request(nr, $, "cmd", {
            cmd: "upsertJobScheduler",
            schedulerId: "bad-1",
            template,
            ...fields,
          });
        await assert.rejects(
          request(nr, $, "cmd", {
            cmd: "upsertJobScheduler",
            repeat: { every: 500 },
          }),
          /A scheduler id is required/,
        );
        await assert.rejects(
          request(nr, $, "cmd", {
            cmd: "upsertJobScheduler",
            schedulerId: "   ",
            repeat: { every: 500 },
          }),
          /A scheduler id is required/,
        );
        await assert.rejects(
          upsert({ repeat: { cron: "* * * * *" } }),
          /requires BullMQ v6 repeat\.pattern and repeat\.tz fields/,
        );
        await assert.rejects(
          upsert({ repeat: { every: 500, utc: true } }),
          /requires BullMQ v6 repeat\.pattern and repeat\.tz fields/,
        );
        await assert.rejects(
          upsert({ repeat: { pattern: "* * * * *", every: 500 } }),
          /Both \.pattern and \.every options are defined/,
        );
        await assert.rejects(
          upsert({ repeat: { pattern: "99 99 * * *" } }),
          /Constraint error|Validation error/,
        );
        // Each failure left nothing behind.
        assert.equal(await producer.getJobSchedulersCount(), 0);
        const counts = await producer.getJobCounts(
          "delayed",
          "waiting",
          "active",
        );
        assert.deepEqual(plain(counts), { delayed: 0, waiting: 0, active: 0 });
      });
    },
  );

  // The example flow: each supported msg.repeat field is accepted and stored.
  fullTest(
    adapter,
    "scheduler example flow upserts every supported msg.repeat field",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("sched-example");
      const queueName = "sched-example";
      const example = readExampleFlow("examples/repeatable_jobs.json");
      await withProducer(adapter, store, queueName, async (producer) => {
        await nr.deploy(
          schedulerFlow(adapter, store, $, queueName, { runs: [] }),
        );
        const fields = [
          "pattern",
          "every",
          "tz",
          "startDate",
          "endDate",
          "limit",
          "immediately",
          "offset",
        ];
        for (const field of fields) {
          const reply = await request(
            nr,
            $,
            "cmd",
            messageFromExampleFunction(example, `fn-repeat-field-${field}`, {}),
          );
          assert.equal(reply.payload.name, "default", field);
        }
        assert.equal(await producer.getJobSchedulersCount(), 8);
        const read = (field) => storedScheduler(producer, `example-${field}`);
        assert.equal((await read("pattern")).pattern, "0 9 * * *");
        assert.equal((await read("every")).every, 5000);
        assert.equal((await read("tz")).tz, "Asia/Tokyo");
        assert.equal(
          (await read("startDate")).startDate,
          Date.parse("2030-01-01T00:00:00Z"),
        );
        // endDate is computed by the example: 30 days from the click.
        const endDate = (await read("endDate")).endDate;
        assert.ok(
          Math.abs(endDate - (Date.now() + 30 * DAY_MS)) < 60000,
          `endDate ${endDate}`,
        );
        assert.equal((await read("limit")).limit, 10);
        assert.equal((await read("immediately")).pattern, "0 0 1 1 *");
        assert.equal((await read("offset")).offset, 3000);
      });
    },
  );

  // The delayed-job example, deployed as shipped (only the connection comes from the adapter).
  // Its Inject nodes are driven in order; each reply or delivery is read from its debug node.
  fullTest(
    adapter,
    "delayed jobs example flow adds, reads, moves, promotes and steps a job",
    { timeout: 90000 },
    async ({ store, nr }) => {
      const example = readExampleFlow("examples/delayed_jobs.json");
      const queues = example.filter(
        (node) => node.type === "bullmq-queue-server",
      );
      assert.equal(queues.length, 2);
      const exampleNodes = example.map((node) =>
        node.type === "bullmq-queue-server"
          ? {
              ...node,
              ...queueNode(
                adapter,
                store,
                node.id,
                `${node.name}-${adapter.name}`,
              ),
            }
          : node,
      );
      await withProducer(
        adapter,
        store,
        `delaycasts-${adapter.name}`,
        async (producer) => {
          await nr.deploy(exampleNodes);
          // Fires an Inject node and returns the next message of a debug node.
          const fire = async (injectId, debugId = "debug-delay-result") => {
            const [rec] = await Promise.all([
              nr.waitFor("debug", (d) => d.id === debugId, {
                after: nr.mark(),
                ms: 20000,
              }),
              nr.inject(injectId),
            ]);
            return rec.data.msg;
          };
          const added = await fire("inject-delay-add");
          assert.equal(added.payload.id, "delayed-report");
          assert.equal(added.payload.delay, 600000);
          assert.equal((await fire("inject-delay-state")).payload, "delayed");
          const listed = await fire("inject-delay-list");
          assert.deepEqual(
            listed.payload.map((job) => job.id),
            ["delayed-report"],
          );

          // getDelayedCount: the job is due in 10 minutes, so a bound 5 minutes ahead counts
          // none and a bound 20 minutes ahead counts it. Each reply equals the queue's own count.
          const counted = async (injectId) => {
            const reply = await fire(injectId);
            assert.equal(
              reply.payload,
              await producer.getDelayedCount(reply.timestamp),
            );
            return reply.payload;
          };
          assert.equal(await counted("inject-delay-count-all"), 1);
          assert.equal(await counted("inject-delay-count-5min"), 0);
          assert.equal(await counted("inject-delay-count-20min"), 1);

          const changed = await fire("inject-delay-change");
          assert.equal(changed.payload.delay, 300000);
          const storedJob = await producer.getJob("delayed-report");
          const storedDelay = storedJob.delay;
          const storedState = await storedJob.getState();
          assert.equal(storedDelay, 300000);
          assert.equal(storedState, "delayed");

          // promoteJob: the worker delivers the job now.
          const [ran] = await Promise.all([
            nr.waitFor("debug", (d) => d.id === "debug-delay-worker", {
              after: nr.mark(),
              ms: 20000,
            }),
            fire("inject-delay-promote"),
          ]);
          assert.equal(ran.data.msg.payload, "report");
          assert.equal(ran.data.msg.job.id, "delayed-report");

          // promoteJobs: the same, for every delayed job. A second job id is used: the first job may
          // not be removed yet, and BullMQ ignores an add whose id still exists.
          await fire("inject-delay-add-second");
          const [ranAll] = await Promise.all([
            nr.waitFor("debug", (d) => d.id === "debug-delay-worker", {
              after: nr.mark(),
              ms: 20000,
            }),
            fire("inject-delay-promote-all"),
          ]);
          assert.equal(ranAll.data.msg.payload, "report");
          assert.equal(ranAll.data.msg.job.id, "delayed-report-2");
          assert.deepEqual(await delayedJobs(producer), []);

          // Debounce: the second add has the same deduplication id and reschedule, so the
          // delayed job keeps its id and data and takes the delay of the second add.
          const debounce = async () => {
            const jobs = await delayedJobs(producer);
            assert.equal(jobs.length, 1);
            return jobs[0];
          };
          const debounced = await fire("inject-debounce-add");
          const firstDebounce = await debounce();
          assert.equal(firstDebounce.id, debounced.payload.id);
          assert.equal(firstDebounce.name, "debounce-report");
          assert.equal(firstDebounce.delay, 300000);
          await fire("inject-debounce-again");
          const secondDebounce = await debounce();
          assert.equal(secondDebounce.id, firstDebounce.id);
          assert.deepEqual(secondDebounce.data, { customerId: "customer-42" });
          assert.equal(secondDebounce.delay, 600000);

          // The step job: delivered twice, the second time at the recorded step.
          const from = nr.mark();
          const [steps] = await Promise.all([
            collect(nr, "debug-step-output", 2, { after: from, ms: 30000 }),
            nr.inject("inject-step-add"),
          ]);
          const [first, second] = steps.map((rec) => rec.data.msg);
          assert.equal(first.job.data.step, "first");
          assert.equal(first.payload, true);
          assert.equal(second.job.data.step, "second");
          assert.equal(second.payload, "step two done");
          const stepProducer = adapter.inspectorQueue(
            `delaysteps-${adapter.name}`,
            store,
          );
          stepProducer.on("error", () => {});
          try {
            const order = await stepProducer.getJob(second.job.id);
            assert.deepEqual(plain(order.data), { step: "second" });
          } finally {
            await stepProducer.close();
          }
        },
      );
    },
  );

  // The scheduler lifecycle example, deployed as shipped.
  fullTest(
    adapter,
    "scheduler lifecycle example flow upserts, changes, limits and removes a scheduler",
    { timeout: 90000 },
    async ({ store, nr }) => {
      const example = readExampleFlow("examples/job_scheduler_lifecycle.json");
      const queueName = `schedulercasts-${adapter.name}`;
      const exampleNodes = example.map((node) =>
        node.type === "bullmq-queue-server"
          ? { ...node, ...queueNode(adapter, store, node.id, queueName) }
          : node,
      );
      await withProducer(adapter, store, queueName, async (producer) => {
        await nr.deploy(exampleNodes);
        const delivery = (payload, after) =>
          nr.waitFor(
            "debug",
            (d) =>
              d.id === "debug-lifecycle-delivery" && d.msg.payload === payload,
            { after, ms: 30000 },
          );
        const result = async (injectId) => {
          const [rec] = await Promise.all([
            nr.waitFor("debug", (d) => d.id === "debug-lifecycle-result", {
              after: nr.mark(),
              ms: 20000,
            }),
            nr.inject(injectId),
          ]);
          return rec.data.msg;
        };

        // Version 1 delivers twice.
        const [firstV1] = await Promise.all([
          delivery("version 1", nr.mark()),
          result("inject-lifecycle-every"),
        ]);
        await delivery("version 1", firstV1.seq);

        // The same id with new data: the deliveries change and no second scheduler appears.
        const [firstV2] = await Promise.all([
          delivery("version 2", nr.mark()),
          result("inject-lifecycle-change"),
        ]);
        assert.equal(firstV2.data.msg.job.name, "heartbeat");
        await delivery("version 2", firstV2.seq);
        assert.equal(await producer.getJobSchedulersCount(), 1);
        const pending = await delayedJobs(producer);
        assert.ok(pending.length <= 1);
        assert.deepEqual(
          pending.map((job) => job.data),
          pending.map(() => ({ payload: "version 2" })),
        );

        // Remove right after a delivery. A late start can bring the next job close, so one
        // heartbeat may still run (checked below).
        const removeFrom = nr.mark();
        const removed = await result("inject-lifecycle-remove");
        assert.equal(removed.payload, true);
        assert.equal(await producer.getJobSchedulersCount(), 0);
        assert.deepEqual(await delayedJobs(producer), []);

        // A limited scheduler delivers twice. Its deliveries are the later positive event:
        // none of the records since the removal is a heartbeat.
        const [secondLimited] = await Promise.all([
          (async () => {
            const one = await delivery("limited", removeFrom);
            return delivery("limited", one.seq);
          })(),
          result("inject-lifecycle-limit"),
        ]);
        const delivered = nr
          .history(removeFrom, secondLimited.seq)
          .filter(
            (rec) =>
              rec.kind === "debug" &&
              rec.data.id === "debug-lifecycle-delivery",
          )
          .map((rec) => rec.data.msg.payload);
        // A heartbeat claimed just before the remove still runs; at most one, and only
        // before the limited deliveries.
        if (delivered[0] === "version 2") delivered.shift();
        assert.deepEqual(delivered, ["limited", "limited"]);
        const read = await result("inject-lifecycle-read");
        assert.equal(read.payload.iterationCount, 2);
        assert.equal(read.payload.limit, 2);
        // The store is the authority: the removed scheduler and its job are gone, and the
        // limited one left nothing pending. A catch-up on a late start can put a due time
        // beyond the second limited delivery, so the delivery window above is only a second
        // check.
        assert.equal(await producer.getJobSchedulersCount(), 1);
        assert.ok(
          (await producer.getJobScheduler("lifecycle-heartbeat")) === undefined,
        );
        await assertNothingPending(producer);
        // The remove step for the limited scheduler makes the walkthrough repeatable.
        const clearedLimited = await result("inject-lifecycle-remove-limited");
        assert.equal(clearedLimited.payload, true);
        assert.equal(await producer.getJobSchedulersCount(), 0);
      });
    },
  );

  // Case 15
  fullTest(
    adapter,
    "scheduler getJobScheduler and getJobSchedulers return the stored fields",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("sched-read");
      const queueName = "sched-read";
      await withProducer(adapter, store, queueName, async (producer) => {
        await nr.deploy(
          schedulerFlow(adapter, store, $, queueName, { runs: [] }),
        );
        // Two days, so the next daily cron slot is always before endDate, even across midnight.
        const endDate = Date.now() + 2 * DAY_MS;
        const upsert = (schedulerId, repeat) =>
          request(nr, $, "cmd", {
            cmd: "upsertJobScheduler",
            schedulerId,
            repeat,
            template,
          });
        const before = Date.now();
        await upsert("read-every", { every: 3600000, limit: 5, endDate });
        await upsert("read-cron", {
          pattern: "0 9 * * *",
          tz: "Asia/Tokyo",
          limit: 3,
          endDate,
        });
        const after = Date.now();

        const rawFields = async (id) => {
          const raw = await producer.getJobScheduler(id);
          return Object.fromEntries(
            [
              "key",
              "name",
              "next",
              "iterationCount",
              "every",
              "pattern",
              "limit",
              "offset",
              "tz",
              "startDate",
              "endDate",
            ]
              .filter((field) => raw[field] !== undefined)
              .map((field) => [field, raw[field]]),
          );
        };
        const stored = {
          "read-every": await rawFields("read-every"),
          "read-cron": await rawFields("read-cron"),
        };
        // The raw store fields, checked against the values sent.
        assert.equal(stored["read-every"].every, 3600000);
        assert.equal(stored["read-every"].limit, 5);
        assert.equal(stored["read-every"].endDate, endDate);
        assert.equal(stored["read-every"].iterationCount, 1);
        assert.equal(stored["read-cron"].pattern, "0 9 * * *");
        assert.equal(stored["read-cron"].tz, "Asia/Tokyo");
        assert.equal(stored["read-cron"].limit, 3);
        assert.equal(stored["read-cron"].endDate, endDate);
        assert.equal(stored["read-cron"].iterationCount, 1);
        // An every scheduler's first job is due at once; the cron one at 09:00 Tokyo (00:00 UTC).
        assert.ok(
          stored["read-every"].next >= before - 100 &&
            stored["read-every"].next <= after + 100,
          `every next ${stored["read-every"].next}`,
        );
        assert.ok(
          [nextUtcHour(before, 0), nextUtcHour(after, 0)].includes(
            stored["read-cron"].next,
          ),
          `cron next ${stored["read-cron"].next}`,
        );

        // The commands return those raw fields, field by field.
        for (const id of ["read-every", "read-cron"]) {
          const one = await request(nr, $, "cmd", {
            cmd: "getJobScheduler",
            schedulerId: id,
          });
          assert.deepEqual(asJson(one.payload), stored[id]);
        }
        const all = await request(nr, $, "cmd", { cmd: "getJobSchedulers" });
        assert.deepEqual(
          asJson(all.payload).sort((a, b) => a.key.localeCompare(b.key)),
          [stored["read-cron"], stored["read-every"]],
        );
        const count = await request(nr, $, "cmd", {
          cmd: "getJobSchedulersCount",
        });
        assert.equal(count.payload, 2);
      });
    },
  );
}

// A leaked client socket or timer keeps a process alive, and only a separate process shows that. This
// is the previously connected case: the worker processed a job (so BullMQ's stalled-job and lock-renewal
// timers are armed), Redis is then cut through a stand-in proxy, and the nodes close. The child
// (test/helpers/shutdown-child.js) must exit with code 0 on its own. A job in flight at the cut is
// covered only by the manual A10 harness.
test(
  "redis only: a connected worker that loses Redis exits by itself after its nodes close",
  { skip: skipFor(REDIS_ADAPTER), timeout: 60000 },
  async () => {
    const store = await REDIS_ADAPTER.start();
    const sockets = new Set();
    let proxy;
    let queue;
    try {
      proxy = net.createServer((client) => {
        const upstream = net.connect(store.port, "127.0.0.1");
        for (const socket of [client, upstream]) {
          sockets.add(socket);
          socket.on("close", () => sockets.delete(socket));
          socket.on("error", () => {});
        }
        client.pipe(upstream);
        upstream.pipe(client);
      });
      proxy.listen(0, "127.0.0.1");
      await once(proxy, "listening");
      queue = new Queue("exit-by-itself", {
        connection: { host: "127.0.0.1", port: store.port },
      });
      await runExitChild("connected", {
        port: proxy.address().port,
        async until(child, signal) {
          // The listener goes up before the add, so an early "armed" is not missed. Both waits run
          // under the one deadline and are awaited together, so neither a stalled reply nor an early
          // rejection can outlive the deadline or go unhandled.
          const armed = once(child, "message", { signal });
          const added = untilAborted(queue.add("probe", {}), signal);
          const [[message]] = await Promise.all([armed, added]);
          assert.equal(message.type, "armed");
          // Cut: stop accepting and drop every live socket, so the worker sees a lost Redis.
          const stopped = once(proxy, "close", { signal });
          proxy.close();
          for (const socket of sockets) {
            socket.destroy();
          }
          await stopped;
        },
      });
    } finally {
      // Nested, so one failed step never skips the next: no proxy, socket, queue or store outlives the test.
      try {
        for (const socket of sockets) {
          socket.destroy();
        }
        if (proxy?.listening) {
          proxy.close();
        }
      } finally {
        try {
          if (queue) {
            try {
              // QUIT over a silent connection can hang, so the close is bounded.
              await untilAborted(queue.close(), AbortSignal.timeout(5000));
            } catch {
              // Not awaited: disconnect() can hang on the same connection. Errors are consumed here.
              void (async () => {
                try {
                  await queue.disconnect();
                } catch {
                  // best effort: the store is stopped next
                }
              })();
            }
          }
        } finally {
          await store.stop();
        }
      }
    }
  },
);

// Settles with `promise`, or rejects with the signal's reason when the signal aborts first.
async function untilAborted(promise, signal) {
  const stop = new AbortController();
  const aborted = (async () => {
    await once(signal, "abort", { signal: stop.signal });
    throw signal.reason;
  })();
  try {
    return await Promise.race([promise, aborted]);
  } finally {
    stop.abort();
  }
}

// Redis-only, and stated rather than skipped: this restarts the store
// process on the same port. The PostgreSQL fixture is a container with a
// Docker-assigned port, so the same proof needs a different test, not this one
// parameterized. It belongs to the full test tier: BULLMQ_INTEGRATION_FULL=1.
// It has its own store and Node-RED child, because the store goes away under it.
//
// BullMQ's Worker emits "ready" only once, so `bullmq run` shows no second "connected" status
// after the restart. Recovery is proven by the status of `bullmq cmd` (the producer
// connection) returning to green AND by `bullmq run` processing a job added afterwards.
test(
  "redis only: worker and producer recover after Redis restarts",
  {
    skip:
      process.env.BULLMQ_INTEGRATION_FULL === "1"
        ? skipFor(REDIS_ADAPTER)
        : "set BULLMQ_INTEGRATION_FULL=1 to run (npm run test:full does)",
    timeout: 60000,
  },
  async () => {
    let redis = await REDIS_ADAPTER.start();
    let nr;
    try {
      nr = await startNodeRed();
      const $ = scope("reconnect");
      await nr.deploy(
        flow(
          queueNode(REDIS_ADAPTER, redis, $("queue"), "reconnectcasts"),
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
        ),
      );
      const cmdStatus = (text) => (s, rec) =>
        rec.id === $("cmd") && s.text === text;

      await request(nr, $, "cmd", {
        cmd: "add",
        payload: "before restart",
        jobopts: { removeOnComplete: true },
      });
      const first = await nextFrom(nr, $("run-out"));
      assert.equal(first.data.msg.payload, "before restart");

      const before = nr.mark();
      const port = redis.port;
      await redis.stop();
      redis = undefined;
      await nr.waitFor("status", cmdStatus("disconnected"), { after: before });

      redis = await REDIS_ADAPTER.start(port);
      await nr.waitFor("status", cmdStatus("connected"), {
        after: before,
        ms: 20000,
        sequence: [cmdStatus("disconnected")],
      });

      await request(nr, $, "cmd", {
        cmd: "add",
        payload: "after restart",
        jobopts: { removeOnComplete: true },
      });
      const second = await nextFrom(nr, $("run-out"), first, 20000);
      assert.equal(second.data.msg.payload, "after restart");
    } finally {
      try {
        await nr?.stop();
      } finally {
        await redis?.stop();
      }
    }
  },
);

// The status vocabulary of bull-queue.js (setConnecting, setConnected, setDisconnected), with
// the colour and shape the editor shows.
const CONNECTING = { fill: "yellow", shape: "ring", text: "connecting" };
const CONNECTED = { fill: "green", shape: "dot", text: "connected" };
const DISCONNECTED = { fill: "red", shape: "ring", text: "disconnected" };

// A node's status records between two cursors, in order, as plain { fill, shape, text } values
// (never the records themselves). A repeat of the previous status is dropped: PostgreSQL
// publishes "connected" twice (the readiness promise resolves, then its ready event fires on
// the next timer tick), and a store that is down emits one error per reconnect attempt.
const statuses = (nr, id, from, until) =>
  nr
    .history(from, until)
    .filter((rec) => rec.kind === "status" && rec.id === id)
    .map(({ data: { fill, shape, text } }) => ({ fill, shape, text }))
    .filter(
      (now, i, all) => JSON.stringify(now) !== JSON.stringify(all[i - 1]),
    );

const statusIs = (id, text) => (s, rec) => rec.id === id && s.text === text;

for (const adapter of ADAPTERS) {
  liveTest(
    adapter,
    "bullmq cmd, events and flow show connecting then connected, and a cmd added by a partial redeploy shows connected at once",
    {},
    async ({ store, nr }) => {
      const $ = scope("status");
      const nodes = (...extra) =>
        flow(
          queueNode(adapter, store, $("queue"), "statuscasts"),
          through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
          {
            id: $("events"),
            type: "bullmq events",
            queue: $("queue"),
            events: "completed",
            wires: [[$("events-out")]],
          },
          debug($("events-out")),
          {
            id: $("flow"),
            type: "bullmq flow",
            queue: $("queue"),
            wires: [[]],
          },
          fence($("fence")),
          ...extra,
        );
      const start = nr.mark();
      await nr.deploy(nodes());
      await Promise.all(
        ["cmd", "events", "flow"].map((name) =>
          nr.waitFor("status", statusIs($(name), "connected"), {
            after: start,
          }),
        ),
      );
      // The fence closes the window: a duplicate "connected" (PostgreSQL) lands before it.
      const settled = await logFence(nr, $("fence"));
      for (const name of ["cmd", "events", "flow"]) {
        assert.deepEqual(
          statuses(nr, $(name), start, settled),
          [CONNECTING, CONNECTED],
          name,
        );
      }

      // The config node survives a partial deploy and is already connected: the new node must
      // read that state at once, and the unchanged nodes must hear nothing.
      const partial = nr.mark();
      await nr.deploy(
        nodes(through($, "cmd2", { type: "bullmq cmd", queue: $("queue") })),
        "nodes",
      );
      await nr.waitFor("status", statusIs($("cmd2"), "connected"), {
        after: partial,
      });
      const after = await logFence(nr, $("fence"));
      assert.deepEqual(statuses(nr, $("cmd2"), partial, after), [CONNECTED]);
      for (const name of ["cmd", "events", "flow"]) {
        assert.deepEqual(statuses(nr, $(name), partial, after), [], name);
      }
    },
  );
}

// Redis-only for the same reason as the restart test above (it stops and starts the store on
// one port), and in the full tier. Both outage phases run on one deployment, in this order:
// a partial redeploy during the outage (the config node and its backend survive) removes one
// bullmq cmd and adds another; then the store comes back. The new node's first status is the
// outage, not a stale green; the removed node (its reader) hears nothing from the recovery.
test(
  "redis only: a node deployed during an outage shows disconnected, a closed node stays silent, and the survivor recovers",
  {
    skip:
      process.env.BULLMQ_INTEGRATION_FULL === "1"
        ? skipFor(REDIS_ADAPTER)
        : "set BULLMQ_INTEGRATION_FULL=1 to run (npm run test:full does)",
    timeout: 60000,
  },
  async () => {
    let redis = await REDIS_ADAPTER.start();
    let nr;
    try {
      nr = await startNodeRed();
      const $ = scope("outage");
      const queue = queueNode(REDIS_ADAPTER, redis, $("queue"), "outagecasts");
      const nodes = (cmd) =>
        flow(
          queue,
          through($, cmd, { type: "bullmq cmd", queue: $("queue") }),
          fence($("fence")),
        );

      await nr.deploy(nodes("cmd1"));
      await nr.waitFor("status", statusIs($("cmd1"), "connected"));

      const port = redis.port;
      const down = nr.mark();
      await redis.stop();
      redis = undefined;
      await nr.waitFor("status", statusIs($("cmd1"), "disconnected"), {
        after: down,
      });

      const partial = nr.mark();
      await nr.deploy(nodes("cmd2"), "nodes");
      await nr.waitFor("status", statusIs($("cmd2"), "disconnected"), {
        after: partial,
      });
      // Every reconnect attempt of the down store repeats "disconnected"; the first status
      // is what matters, and "connected" must never appear.
      assert.deepEqual(statuses(nr, $("cmd2"), partial), [DISCONNECTED]);

      // Taken before the store starts, so a "connected" can only be the recovery: a store that
      // is down cannot produce one. Reconnect attempts that fail while the container starts
      // may add "disconnected" records first, so only the last status is pinned.
      const deployed = nr.mark();
      redis = await REDIS_ADAPTER.start(port);
      await nr.waitFor("status", statusIs($("cmd2"), "connected"), {
        after: deployed,
        ms: 20000,
      });
      const fenced = await logFence(nr, $("fence"));
      assert.deepEqual(
        statuses(nr, $("cmd2"), deployed, fenced).at(-1),
        CONNECTED,
      );
      assert.deepEqual(
        statuses(nr, $("cmd2"), deployed, fenced).filter(
          (status) =>
            status.text !== "disconnected" && status.text !== "connected",
        ),
        [],
        "only disconnected and connected, never a connecting",
      );
      assert.deepEqual(statuses(nr, $("cmd1"), deployed, fenced), []);
    } finally {
      try {
        await nr?.stop();
      } finally {
        await redis?.stop();
      }
    }
  },
);

// Redis-only and full tier, like the tests above. flow, run and events each own a connection and
// an error listener; the config node must add none. With the store gone, each node turns red
// and logs its own error, and nothing is logged under the config node. Duplicate reports are
// not counted here: a Redis resource owns several ioredis connections (a Worker has two), each
// of which reports its own refused connect, so one outage yields several identical lines.
// "One error per node" is asserted where it is deterministic, on PostgreSQL (terminated
// sessions, test/integration-postgres.test.js).
test(
  "redis only: flow, run and events report a lost store on their own node, and the config node reports none",
  {
    skip:
      process.env.BULLMQ_INTEGRATION_FULL === "1"
        ? skipFor(REDIS_ADAPTER)
        : "set BULLMQ_INTEGRATION_FULL=1 to run (npm run test:full does)",
    timeout: 60000,
  },
  async () => {
    let redis = await REDIS_ADAPTER.start();
    let nr;
    try {
      nr = await startNodeRed();
      const $ = scope("lost");
      const owners = {
        flow: "[bullmq flow:lostflow]",
        run: "[bullmq run:lostrun]",
        events: "[bullmq events:lostevents]",
      };
      await nr.deploy(
        flow(
          queueNode(REDIS_ADAPTER, redis, $("queue"), "lostcasts"),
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
          nr.waitFor("status", statusIs($(name), "connected")),
        ),
      );

      const down = nr.mark();
      await redis.stop();
      redis = undefined;
      await Promise.all(
        Object.entries(owners).flatMap(([name, owner]) => [
          nr.waitFor("status", statusIs($(name), "disconnected"), {
            after: down,
          }),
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
      for (const [name, owner] of Object.entries(owners)) {
        assert.ok(
          errors.some((line) => line.includes(owner)),
          `${name} logs its own error`,
        );
        assert.deepEqual(
          statuses(nr, $(name), down, fenced).at(-1),
          DISCONNECTED,
          name,
        );
      }
    } finally {
      try {
        await nr?.stop();
      } finally {
        await redis?.stop();
      }
    }
  },
);

// Twelve bullmq cmd nodes on one config node share its one producer connection: the server
// holds exactly one connection for them (and none for an empty flow), and no per-node backend
// listener passes the emitter's limit of ten (Node reports that as a MaxListenersExceededWarning
// on stderr). One is the measured number on both backends: a Queue holds one ioredis client on
// Redis and one pooled session on PostgreSQL.
//
// Two timing facts shape the counts. A PostgreSQL pool closes an idle session after 10 s, and
// a node that reads "connected" has not necessarily finished its own handshake. So each count
// is taken right after a command through the nodes, one at a time (never in parallel, which
// would open a second pooled session): it resets the idle timer and makes every node's
// connection, if it had its own, really exist. Those counts are one read, asserted directly.
// Only the empty-flow baseline and the teardown are polled, because the server shows a closed
// connection a little after Node-RED closes it. The deadline for those (5 s) is shorter than
// the pool's idle timeout, and a command runs just before the teardown, so a leaked session
// cannot seem to close on its own.
async function connectionsReach(adapter, store, expected) {
  const deadline = AbortSignal.timeout(5000);
  let count;
  for (;;) {
    count = await adapter.connectionCount(store);
    if (count === expected) {
      return;
    }
    try {
      // allow-timer: the server shows closed connections only after it notices the close, so
      // poll its own count every 50 ms until the deadline
      await delay(50, undefined, { signal: deadline });
    } catch {
      throw new Error(
        `expected ${expected} connections, the server holds ${count}`,
      );
    }
  }
}

// Resolves once the server holds at least `expected` connections. A node that reads
// "connected" has not always finished every handshake (QueueEvents duplicates the connection it
// is given and awaits only the duplicate), so an exact read straight after it could see one too
// few. Waiting for the floor first, then reading exactly, still fails on a leak: a leak holds
// more than expected.
async function connectionsAtLeast(adapter, store, expected) {
  const deadline = AbortSignal.timeout(5000);
  for (;;) {
    if ((await adapter.connectionCount(store)) >= expected) {
      return;
    }
    try {
      // allow-timer: the server shows a new connection only after its handshake, so poll the
      // server's own count every 50 ms until the deadline
      await delay(50, undefined, { signal: deadline });
    } catch {
      throw new Error(`the server never held ${expected} connections`);
    }
  }
}

for (const adapter of ADAPTERS) {
  liveTest(
    adapter,
    "twelve bullmq cmd nodes share one producer connection and raise no listener warning",
    {},
    async ({ store, nr }) => {
      const $ = scope("shared");
      const names = (count) =>
        Array.from({ length: count }, (_, i) => `cmd-${i}`);
      const nodes = (count) =>
        flow(
          // A one-session PostgreSQL pool: Queue's background setQueueMeta write can still hold
          // the first session when touch() runs, and a larger pool would then open a second one.
          queueNode(
            adapter,
            store,
            $("queue"),
            "sharedcasts",
            adapter.name === "postgres" ? { max: "1" } : {},
          ),
          names(count)
            .map((name) =>
              through($, name, { type: "bullmq cmd", queue: $("queue") }),
            )
            .flat(),
          fence($("fence")),
        );
      // One command per node, in order.
      const touch = async (count) => {
        for (const name of names(count)) {
          await request(nr, $, name, { cmd: "getJobCounts" });
        }
      };
      // Baseline: an empty flow holds no connection of its own.
      await nr.deploy(flow(fence($("fence"))));
      await connectionsReach(adapter, store, 0);

      const start = nr.mark();
      await nr.deploy(nodes(1));
      await nr.waitFor("status", statusIs($("cmd-0"), "connected"), {
        after: start,
      });
      await touch(1);
      assert.equal(await adapter.connectionCount(store), 1);

      // A partial deploy: the config node and its connection stay, eleven readers are added.
      await nr.deploy(nodes(12), "nodes");
      await Promise.all(
        names(12).map((name) =>
          nr.waitFor("status", statusIs($(name), "connected"), {
            after: start,
          }),
        ),
      );
      await touch(12);
      const settled = await logFence(nr, $("fence"));
      assert.deepEqual(
        nr
          .history(start, settled)
          .filter(
            (rec) =>
              rec.kind === "log" &&
              rec.data.includes("MaxListenersExceededWarning"),
          )
          .map((rec) => rec.data),
        [],
      );
      assert.equal(await adapter.connectionCount(store), 1);

      // Removing the flow closes the connection. A command first, so the idle timer starts now.
      await touch(1);
      await nr.deploy(flow(fence($("fence"))));
      await connectionsReach(adapter, store, 0);
    },
  );
}

// BullMQ rejects a Redis queue name with ":" only after this package has opened the producer
// connection. That connection must close, or every deploy of the bad config leaks a socket.
liveTest(
  REDIS_ADAPTER,
  "a queue name that BullMQ rejects leaves no connection open",
  {},
  async ({ store, nr }) => {
    const $ = scope("badname");
    await nr.deploy(flow(fence($("fence"))));
    await connectionsReach(REDIS_ADAPTER, store, 0);

    const start = nr.mark();
    await nr.deploy(
      flow(
        queueNode(REDIS_ADAPTER, store, $("queue"), "bad:name"),
        through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
        fence($("fence")),
      ),
    );
    const settled = await logFence(nr, $("fence"));
    assert.ok(
      nr
        .history(start, settled)
        .some(
          (r) => r.kind === "log" && /Queue name cannot contain :/.test(r.data),
        ),
      "BullMQ rejected the queue name",
    );

    // A valid queue on the same server: exactly its own connection, no leaked one.
    await nr.deploy(
      flow(
        queueNode(REDIS_ADAPTER, store, $("good"), "goodname"),
        through($, "good", { type: "bullmq cmd", queue: $("good") }),
        fence($("fence")),
      ),
    );
    await request(nr, $, "good", { cmd: "getJobCounts" });
    assert.equal(await REDIS_ADAPTER.connectionCount(store), 1);
    await nr.deploy(flow(fence($("fence"))));
    await connectionsReach(REDIS_ADAPTER, store, 0);
  },
);

// Each of the four BullMQ owners (Queue behind bullmq cmd, Worker behind bullmq run,
// QueueEvents behind bullmq events, FlowProducer behind bullmq flow) opens its own store
// connections, and only removing the flow releases them. The server's count is exact, with one
// owner added at a time (a partial deploy keeps the config node), so each owner is shown to
// bring its own connections: the same 1, 3, 5, 6 on both backends (a Worker and a QueueEvents
// hold two each, a Queue and a FlowProducer one). A removed flow leaves none, which proves every
// owner was tracked and released. On PostgreSQL, BullMQ owns those sessions, and
// application_name names the Worker's session after the config node and the QueueEvents' one
// "<name>:qe". `max: "1"` keeps a background query from opening a second pooled session, and a
// command runs right before each count, because pg closes an idle session after 10 s.
const connected = (id) => (s, rec) =>
  rec.id === id &&
  s.fill === CONNECTED.fill &&
  s.shape === CONNECTED.shape &&
  s.text === CONNECTED.text;

for (const adapter of ADAPTERS) {
  liveTest(
    adapter,
    "queue, worker, events and flow owners each hold their own connections until the flow is removed",
    {},
    async ({ store, nr }) => {
      const $ = scope("owners");
      const OWNERS = [
        {
          id: "run",
          connections: 2,
          node: [
            {
              id: $("run"),
              type: "bullmq run",
              queue: $("queue"),
              completionMode: "immediate",
              concurrency: 1,
              wires: [[$("run-out")]],
            },
            debug($("run-out")),
          ],
        },
        {
          id: "events",
          connections: 2,
          node: [
            {
              id: $("events"),
              type: "bullmq events",
              queue: $("queue"),
              events: "completed",
              wires: [[$("events-out")]],
            },
            debug($("events-out")),
          ],
        },
        {
          id: "flow",
          connections: 1,
          node: through($, "flow", { type: "bullmq flow", queue: $("queue") }),
        },
      ];
      const nodes = (count) =>
        flow(
          queueNode(
            adapter,
            store,
            $("queue"),
            "ownercasts",
            adapter.name === "postgres" ? { max: "1" } : {},
          ),
          through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
          OWNERS.slice(0, count).flatMap((owner) => owner.node),
          fence($("fence")),
        );
      // Baseline: an empty flow holds no connection.
      await nr.deploy(flow(fence($("fence"))));
      await connectionsReach(adapter, store, 0);
      const baseline = await logFence(nr, $("fence"));

      let expected = 1;
      for (let count = 0; count <= OWNERS.length; count += 1) {
        const added = count === 0 ? { id: "cmd" } : OWNERS[count - 1];
        const start = nr.mark();
        await Promise.all([
          nr.waitFor("status", connected($(added.id)), { after: start }),
          nr.deploy(nodes(count), count === 0 ? "full" : "nodes"),
        ]);
        expected += count === 0 ? 0 : added.connections;
        if (count === OWNERS.length) {
          await request(nr, $, "flow", {
            payload: { name: "parent", queueName: "ownercasts", data: {} },
          });
        }
        await request(nr, $, "cmd", { cmd: "getJobCounts" });
        // The floor first (see connectionsAtLeast), then the fence, then one exact read.
        await connectionsAtLeast(adapter, store, expected);
        await logFence(nr, $("fence"));
        assert.equal(
          await adapter.connectionCount(store),
          expected,
          `after adding ${added.id}`,
        );
      }

      if (adapter.name === "postgres") {
        assert.deepEqual(await adapter.sessionNames(store), [
          "",
          "",
          "",
          "",
          "ownercasts",
          "ownercasts:qe",
        ]);
      }
      const settled = await logFence(nr, $("fence"));
      assert.deepEqual(
        nr
          .history(baseline, settled)
          .filter((rec) => rec.kind === "log" && /\[error\]/.test(rec.data))
          .map((rec) => rec.data),
        [],
      );

      // Removing the flow closes every owner. A command first, so the idle timer starts now.
      await request(nr, $, "cmd", { cmd: "getJobCounts" });
      await nr.deploy(flow(fence($("fence"))));
      await connectionsReach(adapter, store, 0);
    },
  );
}

// Telemetry (docs/TELEMETRY.md), live on both backends. This child preloads
// test/helpers/otel-recorder.js, which registers recording tracer and meter providers the way a
// host does (NODE_OPTIONS or settings.js); the config node reads them when it builds its client.
// One flow holds a traced queue, an untraced one, and a traced one with metrics off, so the test
// shows the records of the switch on and their absence with a switch off. Each of the last two
// queues runs two jobs: its worker has concurrency 1, so the second job's delivery proves the
// first job is complete, with every span and metric of it already recorded; the test then waits
// until both jobs are completed in the store, before the fence that ends the checked history.

// Resolves when every job in `ids` is completed in the store. A worker records its completion
// span and metric after the store call returns, so the store is the earliest place that shows
// the end of a job.
async function untilCompleted(adapter, store, queueName, ids) {
  await withProducer(adapter, store, queueName, async (producer) => {
    const deadline = AbortSignal.timeout(10000);
    for (const id of ids) {
      while ((await producer.getJobState(id)) !== "completed") {
        deadline.throwIfAborted();
        // allow-timer: the store has no completion event for a bare Queue, so poll the job's
        // state every 50 ms, up to the deadline above
        await delay(50, undefined, { signal: deadline });
      }
    }
  });
}

for (const adapter of ADAPTERS) {
  liveTest(
    adapter,
    "telemetry records producer and consumer spans and job metrics, and nothing when off",
    { timeout: 90000 },
    async ({ store }) => {
      const $ = scope("telemetry");
      const traced = "telemetry-on";
      const untraced = "telemetry-off";
      const noMetrics = "telemetry-nometrics";
      const named = "telemetry-named";
      const nr = await startNodeRed({
        nodeArgs: [
          "--require",
          path.join(__dirname, "helpers", "otel-recorder.js"),
        ],
      });
      try {
        const runNode = (id, queue, out) => ({
          id: $(id),
          type: "bullmq run",
          queue: $(queue),
          completionMode: "immediate",
          concurrency: 1,
          wires: [[$(out)]],
        });
        await nr.deploy(
          flow(
            // A blank telemetryServiceName: the tracer and meter take the queue name.
            queueNode(adapter, store, $("queue"), traced, {
              telemetry: true,
              telemetryMetrics: true,
            }),
            queueNode(adapter, store, $("plain-queue"), untraced),
            // A telemetryServiceName replaces the queue name as the tracer name.
            queueNode(adapter, store, $("named-queue"), named, {
              telemetry: true,
              telemetryServiceName: "named-service",
            }),
            through($, "named-cmd", {
              type: "bullmq cmd",
              queue: $("named-queue"),
            }),
            // Spans only: telemetryMetrics stays off.
            queueNode(adapter, store, $("nm-queue"), noMetrics, {
              telemetry: true,
            }),
            through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
            through($, "plain-cmd", {
              type: "bullmq cmd",
              queue: $("plain-queue"),
            }),
            through($, "nm-cmd", { type: "bullmq cmd", queue: $("nm-queue") }),
            runNode("run", "queue", "run-out"),
            runNode("nm-run", "nm-queue", "nm-out"),
            debug($("nm-out")),
            runNode("plain-run", "plain-queue", "plain-out"),
            debug($("run-out")),
            debug($("plain-out")),
            fence($("fence")),
          ),
        );
        await logFence(nr, $("fence"));
        const start = nr.mark();

        // The untraced queue first: two jobs run to the end and record nothing.
        const ids = ["one", "two"];
        const addTwo = (cmd) =>
          Promise.all(
            ids.map((jobId) =>
              request(nr, $, cmd, {
                cmd: "add",
                payload: jobId,
                jobopts: { jobId },
              }),
            ),
          );
        await Promise.all([
          collect(nr, $("plain-out"), 2, { ms: 10000, after: start }),
          addTwo("plain-cmd"),
        ]);
        await untilCompleted(adapter, store, untraced, ids);

        // Metrics off: spans, but no bullmq.* metric point.
        const spanOf = (kind) =>
          otel(
            nr,
            (r) =>
              r.kind === "span" &&
              r.name === kind &&
              r.attributes?.["bullmq.queue.name"] === noMetrics,
            start,
          );
        await Promise.all([
          collect(nr, $("nm-out"), 2, { ms: 10000, after: start }),
          spanOf(`add ${noMetrics}.default`),
          spanOf(`process ${noMetrics}`),
          addTwo("nm-cmd"),
        ]);
        await untilCompleted(adapter, store, noMetrics, ids);

        // A service name: the span comes from a tracer of that name, not of the queue.
        const [namedAdd] = await Promise.all([
          otel(
            nr,
            (r) =>
              r.kind === "span" &&
              r.name === `add ${named}.default` &&
              r.attributes?.["bullmq.queue.name"] === named,
            start,
          ),
          request(nr, $, "named-cmd", { cmd: "add", payload: "named" }),
        ]);
        assert.equal(
          JSON.parse(namedAdd.data.slice("otel:".length)).tracer,
          "named-service",
        );

        // The traced queue: arm every wait before the add, after one cursor.
        const beforeAdd = nr.mark();
        const ran = nr.waitFor("debug", (d) => d.id === $("run-out"), {
          ms: 10000,
          after: beforeAdd,
        });
        const forQueue = (r) => r.attributes?.["bullmq.queue.name"] === traced;
        const metric = (name) =>
          otel(
            nr,
            (r) => r.kind === "metric" && r.name === name && forQueue(r),
            beforeAdd,
          );
        const [, addSpan, processSpan, completed, duration] = (
          await Promise.all([
            Promise.all([
              ran,
              otel(
                nr,
                (r) =>
                  r.kind === "span" &&
                  r.name === `add ${traced}.default` &&
                  forQueue(r),
                beforeAdd,
              ),
              otel(
                nr,
                (r) =>
                  r.kind === "span" &&
                  r.name === `process ${traced}` &&
                  forQueue(r),
                beforeAdd,
              ),
              metric("bullmq.jobs.completed"),
              metric("bullmq.job.duration"),
            ]),
            request(nr, $, "cmd", {
              cmd: "add",
              payload: "traced",
              jobopts: { jobId: "telemetry-1" },
            }),
          ])
        )[0];
        const { version } = require("../package.json");
        const span = (rec) => JSON.parse(rec.data.slice("otel:".length));

        // The producer span of the add and the consumer span of the run (SpanKind 3 and 4),
        // with the attributes BullMQ sets, from a tracer named after the queue.
        const add = span(addSpan);
        assert.equal(add.spanKind, 3);
        assert.equal(add.tracer, traced);
        assert.equal(add.version, version);
        assert.equal(add.attributes["bullmq.job.id"], "telemetry-1");
        assert.equal(add.attributes["bullmq.job.name"], "default");
        const processed = span(processSpan);
        assert.equal(processed.spanKind, 4);
        assert.equal(processed.tracer, traced);
        assert.equal(processed.attributes["bullmq.job.id"], "telemetry-1");

        // The metrics docs/TELEMETRY.md names, from a meter named after the queue.
        const done = span(completed);
        assert.equal(done.meter, traced);
        assert.equal(done.version, version);
        assert.equal(done.value, 1);
        assert.equal(done.attributes["bullmq.job.name"], "default");
        const timed = span(duration);
        assert.equal(timed.meter, traced);
        assert.equal(typeof timed.value, "number");
        assert.ok(timed.value >= 0);

        // The later traced records prove the recorder was live all along: the jobs of the
        // untraced and metrics-off queues, which ran before them, left no forbidden record
        // and no error.
        const settled = await logFence(nr, $("fence"));
        const records = nr.history(start, settled);
        assert.deepEqual(
          records
            .filter(
              (rec) =>
                rec.kind === "log" &&
                rec.data.startsWith("otel:") &&
                rec.data.includes(untraced),
            )
            .map((rec) => rec.data),
          [],
        );
        assert.deepEqual(
          records
            .filter(
              (rec) =>
                rec.kind === "log" &&
                rec.data.startsWith("otel:") &&
                JSON.parse(rec.data.slice("otel:".length)).kind === "metric" &&
                rec.data.includes(noMetrics),
            )
            .map((rec) => rec.data),
          [],
        );
        assert.deepEqual(
          records
            .filter((rec) => rec.kind === "log" && /\[error\]/.test(rec.data))
            .map((rec) => rec.data),
          [],
        );
      } finally {
        await nr.stop();
      }
    },
  );
}

// The examples of the help: each one runs on both backends at the documented time.
for (const adapter of ADAPTERS) {
  fullTest(
    adapter,
    "scheduler cron examples with a seconds field give the documented next time",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("sched-cron-docs");
      const queueName = "sched-cron-docs";
      await withProducer(adapter, store, queueName, async (producer) => {
        // A producer only: every job stays delayed, so the store holds each next time.
        await nr.deploy(
          schedulerFlow(adapter, store, $, queueName, { runs: [] }),
        );
        // A future startDate is the fixed reference: BullMQ computes `next` after it, so the
        // expected time depends on the pattern alone and the test waits for no clock.
        // 2031-03-03 is a Monday and 2031-03-07 is a Friday.
        const at = (day, h, m, s) => Date.UTC(2031, 2, day, h, m, s);
        const cases = [
          ["every-10s", "*/10 * * * * *", at(3, 0, 0, 0), at(3, 0, 0, 10)],
          [
            "weekday-same-day",
            "0 30 9 * * 1-5",
            at(3, 0, 0, 0),
            at(3, 9, 30, 0),
          ],
          // After 09:30 on Friday, the next weekday run is Monday.
          [
            "weekday-weekend",
            "0 30 9 * * 1-5",
            at(7, 10, 0, 0),
            at(10, 9, 30, 0),
          ],
        ];
        for (const [id, pattern, startDate, expected] of cases) {
          await request(nr, $, "cmd", {
            cmd: "upsertJobScheduler",
            schedulerId: id,
            repeat: { pattern, tz: "UTC", startDate },
            template: { name: "cron-doc", data: { payload: id } },
          });
          const stored = await storedScheduler(producer, id);
          assert.equal(stored.pattern, pattern);
          assert.equal(stored.next, expected, `${id} next ${stored.next}`);
        }
      });
    },
  );
}

// A failing child, and the three flow failure options of its opts, through bullmq flow.
for (const adapter of ADAPTERS) {
  liveTest(
    adapter,
    "flow failure options fail the parent, ignore the failed child or remove it",
    { timeout: 90000 },
    async ({ store, nr }) => {
      const $ = scope("flowfail");
      const queueName = "flowfailcasts";
      await withProducer(adapter, store, queueName, async (inspector) => {
        await nr.deploy(
          flow(
            ackFlow(adapter, store, $, queueName).slice(1),
            through($, "flow", { type: "bullmq flow", queue: $("queue") }),
          ),
        );
        await proveEventsLive($, nr, { delay: 600000 }, "delayed", {
          observer: await adapter.eventsObserver(store),
          queue: queueName,
        });
        const ack = ackHelpers(nr, $, inspector);
        // The fail action sends no reply, so there is no request to wait on.
        const failJob = (active, error) =>
          nr.send($("job-in"), { ...active, cmd: "fail", error });
        // Adds parent and child, fails the child, and returns what the parent does next.
        const failChild = async (prefix, childOpts, parentNext) => {
          const parent = `${prefix}-parent`;
          const child = `${prefix}-child`;
          const [active] = await Promise.all([
            ack.nextActivation(child),
            request(nr, $, "flow", {
              payload: {
                name: "parent",
                queueName,
                data: { payload: "parent" },
                opts: {
                  jobId: parent,
                  removeOnComplete: false,
                  removeOnFail: false,
                },
                children: [
                  {
                    name: "child",
                    queueName,
                    data: { payload: "child" },
                    opts: { jobId: child, removeOnFail: false, ...childOpts },
                  },
                ],
              },
            }),
          ]);
          const [next] = await Promise.all([
            parentNext(parent),
            failJob(active, "child failed"),
          ]);
          assert.equal(await ack.state(child), "failed");
          return { parent, next };
        };
        const counts = async (parent) =>
          plain(await (await inspector.getJob(parent)).getDependenciesCount());

        // failParentOnFailure: the parent fails with the child.
        let run = await failChild(
          "fail",
          { failParentOnFailure: true },
          (parent) => ack.finished(parent, "failed"),
        );
        assert.equal(await ack.state(run.parent), "failed");

        // ignoreDependencyOnFailure: the parent runs and completes; the child is ignored.
        run = await failChild(
          "ignore",
          { ignoreDependencyOnFailure: true },
          (parent) => ack.nextActivation(parent),
        );
        await ack.complete(run.next, run.parent);
        assert.deepEqual(await counts(run.parent), {
          processed: 0,
          unprocessed: 0,
          ignored: 1,
          failed: 0,
        });

        // removeDependencyOnFailure: the parent completes; the child leaves its dependencies.
        run = await failChild(
          "remove",
          { removeDependencyOnFailure: true },
          (parent) => ack.nextActivation(parent),
        );
        await ack.complete(run.next, run.parent);
        assert.deepEqual(await counts(run.parent), {
          processed: 0,
          unprocessed: 0,
          ignored: 0,
          failed: 0,
        });
      });
    },
  );

  liveTest(
    adapter,
    "exponential backoff with attempts 3 retries a failing job twice before it fails",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const $ = scope("retry3");
      const queueName = "retry3casts";
      await withProducer(adapter, store, queueName, async (inspector) => {
        await nr.deploy(ackFlow(adapter, store, $, queueName));
        await proveEventsLive($, nr, { delay: 600000 }, "delayed", {
          observer: await adapter.eventsObserver(store),
          queue: queueName,
        });
        const ack = ackHelpers(nr, $, inspector);
        // The fail action sends no reply, so there is no request to wait on.
        const failJob = (active, error) =>
          nr.send($("job-in"), { ...active, cmd: "fail", error });
        const id = "retry-me";
        let [active] = await Promise.all([
          ack.nextActivation(id),
          request(nr, $, "cmd", {
            cmd: "add",
            payload: "x",
            jobopts: {
              jobId: id,
              attempts: 3,
              backoff: { type: "exponential", delay: BACKOFF_MS },
              removeOnFail: false,
            },
          }),
        ]);
        const delays = [];
        for (let attempt = 1; attempt <= 3; attempt++) {
          // The worker message carries the counts as literals: a flow that escalates after
          // repeated failures reads them from msg.job.
          assert.equal(active.job.attemptsMade, attempt - 1);
          assert.equal(active.job.attemptsStarted, attempt);
          // The store counts each failed attempt and each start.
          const { opts, attemptsMade, attemptsStarted } =
            await inspector.getJob(id);
          assert.deepEqual(plain(opts.backoff), {
            type: "exponential",
            delay: BACKOFF_MS,
          });
          assert.equal(attemptsMade, attempt - 1);
          assert.equal(attemptsStarted, attempt);
          // The first two failures retry: BullMQ moves the job to delayed and stores the delay
          // it chose. The base delay is large, so the job stays delayed while the test reads
          // that delay, then the test promotes it. The third failure is final: BullMQ emits
          // "failed" only then.
          if (attempt < 3) {
            await Promise.all([
              nr.waitFor(
                "debug",
                (d) =>
                  d.id === $("events-out") &&
                  d.msg.topic === "delayed" &&
                  String(d.msg.payload.jobId) === id,
                { ms: 10000, after: nr.mark() },
              ),
              failJob(active, `attempt ${attempt}`),
            ]);
            const delayed = await inspector.getJob(id);
            assert.equal(await delayed.getState(), "delayed");
            delays.push(Number(delayed.delay));
            const [next] = await Promise.all([
              ack.nextActivation(id),
              delayed.promote(),
            ]);
            active = next.data?.msg ?? next;
          } else {
            await Promise.all([
              ack.finished(id, "failed"),
              failJob(active, `attempt ${attempt}`),
            ]);
          }
        }
        // Exponential: the first retry waits the base delay, the second waits double. A fixed
        // backoff would store the same delay twice.
        assert.deepEqual(delays, [BACKOFF_MS, 2 * BACKOFF_MS]);
        const final = await inspector.getJob(id);
        assert.equal(await final.getState(), "failed");
        assert.equal(final.attemptsMade, 3);
        assert.equal(final.attemptsStarted, 3);
      });
    },
  );
}
