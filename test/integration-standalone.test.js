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
const fs = require("node:fs");
const path = require("node:path");
const { setTimeout: delay } = require("node:timers/promises");
const test = require("node:test");
const vm = require("node:vm");

const { serializeJob } = require("../lib/serialization");
const { serializeScheduler } = require("../lib/scheduler");
const { debug, fence, flow } = require("./helpers/flows");
const {
  collect,
  createLiveSuite,
  logFence,
  proveEventsLive,
  request,
  scope,
  through,
} = require("./helpers/live");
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

// The config node's credentials travel in the deploy body, never in the flow itself.
function queueNode(adapter, store, id, name, extra = {}) {
  return {
    ...adapter.queueConfig(id, name, store, extra),
    credentials: adapter.credentials(store).queue,
  };
}

// The flow of the acknowledgement tests: a manual worker, a bullmq job node that takes its
// action from msg.cmd, and an events node that reports each job's outcome.
function ackFlow(adapter, store, $, queueName) {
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
      ackTimeout: 300000,
      concurrency: 1,
      wires: [[$("active")]],
    },
    debug($("active")),
    through($, "job", { type: "bullmq job", action: "complete" }),
    fence($("fence")),
  );
}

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
          jobopts: { jobId: "dj-1", delay: 600000, attempts: 3 },
        });
        const seedWindow = { from: seedFrom, to: Date.now() };
        assertJobShape(seed);
        await sameAsStore(producer, seed, "created", seedWindow);
        assert.equal(seed.id, "dj-1");
        assert.equal(seed.name, "seed-name");
        assert.deepEqual(seed.data, { k: "v" });
        assert.equal(seed.opts.attempts, 3);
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
