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
const path = require("node:path");
const test = require("node:test");
const vm = require("node:vm");

const { catchNode, debug, flow, httpIn } = require("./helpers/flows");
const { startNodeRed } = require("./helpers/node-red");
const { ADAPTERS, REDIS_ADAPTER } = require("./helpers/stores");

const enabled = process.env.BULLMQ_INTEGRATION === "1";

// One store and one Node-RED child per backend, started by the first test that needs them and
// stopped once by the file-level hook below. stop() throws if the child needed SIGKILL.
const fixtures = new Map();

async function startFixture(adapter) {
  const store = await adapter.start();
  try {
    return { store, nr: await startNodeRed() };
  } catch (err) {
    await store.stop();
    throw err;
  }
}

function fixture(adapter) {
  if (!fixtures.has(adapter.name)) {
    fixtures.set(adapter.name, startFixture(adapter));
  }
  return fixtures.get(adapter.name);
}

// Each backend tears down on its own, so a stuck one cannot keep the other up.
test.after(async () => {
  const errors = [];
  await Promise.all(
    [...fixtures.values()].map(async (pending) => {
      let started;
      try {
        started = await pending;
      } catch {
        return; // startFixture already cleaned up
      }
      // A timed-out body may still run: give it up to 30 s to finish, then stop anyway.
      await Promise.race([
        started.busy,
        once(AbortSignal.timeout(30000), "abort"),
      ]);
      try {
        await started.nr.stop();
      } catch (err) {
        errors.push(err);
      }
      await started.store.stop();
    }),
  );
  if (errors.length > 0) {
    throw errors[0];
  }
});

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
  test(
    `${adapter.name}: ${name}`,
    // Every shared test has a deadline, so a stuck body fails instead of blocking the
    // next test and the teardown. A test can set its own.
    { skip: skipFor(adapter), timeout: 60000, ...options },
    async (t) => {
      const shared = await fixture(adapter);
      // node:test reports a timeout while the body can still run. Bodies on one child
      // form a queue: each is chained to the previous one before any await, so two
      // bodies never run (and deploy) at the same time, even after several timeouts.
      const previous = shared.busy;
      const run = (async () => {
        await previous?.catch(() => {});
        // This test already timed out while it waited: do not start it late.
        t.signal.throwIfAborted();
        return body({ adapter, store: shared.store, nr: shared.nr });
      })();
      shared.busy = run.catch(() => {});
      await run;
    },
  );
}

// "-" keeps ids safe inside the http in URL.
const scope = (prefix) => (name) => `${prefix}-${name}`;

// The config node's credentials travel in the deploy body, never in the flow itself.
function queueNode(adapter, store, id, name, extra = {}) {
  return {
    ...adapter.queueConfig(id, name, store, extra),
    credentials: adapter.credentials(store).queue,
  };
}

// `node` driven over HTTP: messages go in through `<name>-in`; the node's output lands in the
// debug node `<name>-out` and a failure in `<name>-err` (a Catch node scoped to the node).
function through($, name, node) {
  return [
    ...httpIn($(`${name}-in`), [$(name)]),
    { ...node, id: $(name), wires: [[$(`${name}-out`)]] },
    debug($(`${name}-out`)),
    catchNode($(`${name}-catch`), [$(name)], [$(`${name}-err`)]),
    debug($(`${name}-err`)),
  ];
}

let sequence = 0;

// Sends `fields` into `through($, name, ...)` and resolves to the message that came out. A
// unique topic ties the reply to this call. A failure of the node rejects with its message.
async function request(nr, $, name, fields, ms = 10000) {
  const topic = `${name}-${++sequence}`;
  // The wait starts before the send, so `ms` covers the HTTP request and the reply.
  const reply = nr.waitFor(
    "debug",
    (d) =>
      d.msg?.topic === topic &&
      (d.id === $(`${name}-out`) || d.id === $(`${name}-err`)),
    { ms },
  );
  reply.catch(() => {}); // observed below; a failed send must not leave it unhandled
  await nr.send($(`${name}-in`), { ...fields, topic }, ms);
  const rec = await reply;
  if (rec.data.id === $(`${name}-err`)) {
    throw new Error(`${name} failed: ${rec.data.msg.error?.message}`);
  }
  return rec.data.msg;
}

// The next `count` debug records of node `id`, in order.
// `ms` is one deadline for all `count` records, not a window for each record.
async function collect(nr, id, count, { ms = 10000, after } = {}) {
  const records = [];
  const deadline = Date.now() + ms;
  while (records.length < count) {
    records.push(
      await nr.waitFor("debug", (d) => d.id === id, {
        ms: Math.max(1, deadline - Date.now()),
        after: records.at(-1)?.seq ?? after,
      }),
    );
  }
  return records;
}

// The next record of debug node `id` after `previous` (a record), or the first of the deploy.
function nextFrom(nr, id, previous, ms) {
  return nr.waitFor("debug", (d) => d.id === id, {
    ms,
    after: previous?.seq,
  });
}

// QueueEvents.waitUntilReady() resolves when the connection is ready, NOT when its blocking
// stream read is live, so an event written first can be lost. Prove the subscription instead:
// add probe jobs until the events node reports one. A probe event proves that the stream read
// is live, so the events the test asserts on afterwards cannot be missed. `probeOptions` and
// `event` choose a probe the test's own worker (if any) will not pick up: a delayed job emits
// "delayed" and stays out of every worker's way.
async function proveEventsLive($, nr, probeOptions, event) {
  await nr.waitFor(
    "status",
    (s, rec) => rec.id === $("events") && s.text === "connected",
  );
  for (let attempt = 1; attempt <= 20; attempt += 1) {
    await request(nr, $, "cmd", {
      cmd: "add",
      payload: "events probe",
      jobopts: { jobId: `probe-${attempt}`, ...probeOptions },
    });
    try {
      await nr.waitFor(
        "debug",
        (d) =>
          d.id === $("events-out") &&
          d.msg.topic === event &&
          String(d.msg.payload.jobId).startsWith("probe-"),
        { ms: 500 },
      );
      return;
    } catch (err) {
      if (!err.message.startsWith("timed out")) {
        throw err;
      }
    }
  }
  throw new Error("bullmq events never reported a probe job");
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
      const ranWait = nextFrom(nr, $("run-out"), undefined, 10000);
      ranWait.catch(() => {});
      const added = await request(nr, $, "cmd", {
        cmd: "add",
        payload: "hello standalone redis",
        jobopts: { removeOnComplete: true },
      });
      assert.equal(added.payload.name, "default");
      const ran = await ranWait;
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
      await proveEventsLive($, nr, {}, "waiting");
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
      await proveEventsLive($, nr, { delay: 600000 }, "delayed");

      // Both waits start before the add and share one 10 s deadline, as before the migration.
      const start = nr.mark();
      const outputs = collect(nr, $("job-out"), 2, { after: start });
      outputs.catch(() => {});
      const failedEvent = nr.waitFor(
        "debug",
        (d) =>
          d.id === $("events-out") &&
          d.msg.topic === "failed" &&
          d.msg.payload.jobId === "cancel-me",
        { after: start, ms: 10000 },
      );
      failedEvent.catch(() => {});
      await request(nr, $, "cmd", {
        cmd: "add",
        payload: "cancel me",
        jobopts: { jobId: "cancel-me", attempts: 2, removeOnFail: false },
      });

      // Proves the arity-3 processor really did make BullMQ create and track an
      // AbortController for this job: cancelJob returns false when no
      // cancellable processor is registered.
      const cancelOutputs = await outputs;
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
      const failed = await failedEvent;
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

  liveTest(
    adapter,
    "bullmq flow addBulk creates trees across separate queues atomically",
    {},
    async ({ store, nr }) => {
      const $ = scope("bulk");
      await nr.deploy(
        flow(
          queueNode(adapter, store, $("queue"), "bulkcasts"),
          through($, "flow", { type: "bullmq flow", queue: $("queue") }),
        ),
      );

      const added = await request(nr, $, "flow", {
        payload: [
          { name: "one", queueName: "bulk-a", data: { n: 1 } },
          { name: "two", queueName: "bulk-b", data: { n: 2 } },
        ],
      });
      assert.equal(added.payload.length, 2);

      // Both queues really got their job, which is what addBulk buys over
      // two separate add() calls. Counted through BullMQ's own API rather
      // than raw Redis keys, so it means the same on either backend.
      const inspectors = ["bulk-a", "bulk-b"].map((bulkQueue) =>
        adapter.inspectorQueue(bulkQueue, store),
      );
      try {
        for (const inspector of inspectors) {
          inspector.on("error", () => {});
          assert.equal(await inspector.getWaitingCount(), 1);
        }
      } finally {
        await Promise.all(inspectors.map((inspector) => inspector.close()));
      }
    },
  );

  // Standing parity proof, derived from lib/commands.js's own switch rather
  // than a hand-kept list. BullMQ documents API parity between its backends,
  // but that claim covers the library, not this package's forty-odd msg.cmd
  // values -- and the PostgreSQL adapter genuinely does not implement
  // everything. Adding a command therefore fails this test until it is either
  // exercised here or excused with a reason, so a gap is visible rather than
  // discovered by a user.
  //
  // Every probe declares the SAME expectation for both backends. A command
  // that works on Redis and fails on PostgreSQL breaks the postgres run,
  // which is the divergence worth catching.
  liveTest(
    adapter,
    "every msg.cmd in the dispatch switch behaves the same",
    { timeout: 60000 },
    async ({ store, nr }) => {
      const source = fs.readFileSync(
        path.join(__dirname, "..", "lib", "commands.js"),
        "utf8",
      );
      const declared = new Set(
        [...source.matchAll(/case "([a-zA-Z]+)":/g)].map((m) => m[1]),
      );

      const $ = scope("parity");
      await nr.deploy(
        flow(
          queueNode(adapter, store, $("queue"), "paritycasts"),
          through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
        ),
      );

      // Seeded first so the job-scoped commands have something real to act
      // on, and read back so the probes use the id BullMQ actually assigned.
      const seeded = await request(nr, $, "cmd", {
        cmd: "add",
        payload: "parity seed",
        jobopts: { delay: 60000 },
      });
      const jobId = seeded.payload.id;

      // Ordered: reads and reversible writes first, destructive last, so an
      // earlier probe never invalidates a later one.
      const probes = [
        ["addBulk", { payload: [{ name: "bulk", data: { n: 1 } }] }],
        ["getJob", { jobId }],
        ["getJobs", { types: ["delayed"] }],
        ["getJobState", { jobId }],
        ["getJobCounts", {}],
        ["getCountsPerPriority", { priorities: [0, 1] }],
        ["addJobLog", { jobId, logRow: "parity log" }],
        ["getJobLogs", { jobId }],
        ["changePriority", { jobId, priority: 2 }],
        ["changeDelay", { jobId, delay: 30000 }],
        ["getDelayed", {}],
        ["getPrioritized", {}],
        ["promoteJob", { jobId }],
        ["promoteJobs", {}],
        ["getDeduplicationJobId", { deduplicationId: "parity-dedup" }],
        ["removeDeduplicationKey", { deduplicationId: "parity-dedup" }],
        ["getVersion", {}],
        ["isPaused", {}],
        ["isMaxed", {}],
        ["pause", {}],
        ["resume", {}],
        ["getGlobalConcurrency", {}],
        ["setGlobalConcurrency", { concurrency: 5 }],
        ["removeGlobalConcurrency", {}],
        ["setGlobalRateLimit", { max: 10, duration: 1000 }],
        ["getGlobalRateLimit", {}],
        ["getRateLimitTtl", { maxJobs: 10 }],
        ["removeGlobalRateLimit", {}],
        ["rateLimit", { duration: 1000 }],
        ["removeRateLimitKey", {}],
        [
          "upsertJobScheduler",
          {
            schedulerId: "parity-scheduler",
            repeat: { pattern: "0 0 * * *" },
          },
        ],
        ["getJobScheduler", { schedulerId: "parity-scheduler" }],
        ["getJobSchedulers", {}],
        ["getJobSchedulersCount", {}],
        ["removeJobScheduler", { schedulerId: "parity-scheduler" }],
        ["retryJobs", {}],
        ["exportPrometheusMetrics", {}],
        ["removeJob", { jobId }],
        ["clean", { grace: 0, state: "completed" }],
        ["drain", {}],
        ["stopAndRemoveAllJobs", {}],
      ];

      // retryJob needs a job in a failed state, which this producer-only
      // flow has no way to create: nothing here runs a job, let alone fails
      // one. It is exercised on a live backend by the cancelJob test, whose
      // retries go through the same job.retry() path.
      const excused = new Map([
        ["retryJob", "needs a failed job; covered by the cancelJob test"],
        ["add", "used above to seed this test"],
      ]);

      const covered = new Set([
        ...probes.map(([command]) => command),
        ...excused.keys(),
      ]);
      assert.deepEqual(
        [...declared].filter((command) => !covered.has(command)).sort(),
        [],
        "every msg.cmd in lib/commands.js must be exercised here or excused with a reason",
      );
      assert.deepEqual(
        [...covered].filter((command) => !declared.has(command)).sort(),
        [],
        "this list names a command the dispatch switch no longer has",
      );

      for (const [command, fields] of probes) {
        // A failing command reaches the Catch node, and one that sends nothing times out
        // after its own short deadline, so the first divergence fails immediately by name.
        // Collecting them all instead would spend the whole test budget re-timing-out on
        // every remaining probe and report only that the test timed out.
        try {
          await request(nr, $, "cmd", { cmd: command, ...fields }, 5000);
        } catch (err) {
          assert.fail(
            `${adapter.name} could not run msg.cmd "${command}": ${err.message}`,
          );
        }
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
      await proveEventsLive($, nr, { delay: 600000 }, "delayed");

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
      const delivered = collect(nr, $("run-out"), 8, {
        ms: 30000,
        after: nr.mark(),
      });
      delivered.catch(() => {});
      const enqueued = await request(
        nr,
        $,
        "cmd",
        messageFromExampleFunction(example, "fn-notify-schedule", {
          payload: schedule,
        }),
      );
      assert.equal(
        enqueued.payload.length,
        8,
        "addBulk must enqueue every notification in the series",
      );

      const messages = (await delivered).map((rec) => rec.data.msg);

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
      const repeated = collect(nr, $("run-out"), 2, {
        ms: 30000,
        after: nr.mark(),
      });
      repeated.catch(() => {});
      const upserted = await request(nr, $, "cmd", scheduled);
      assert.ok(upserted.payload, "upsertJobScheduler must return the job");

      const messages = (await repeated).map((rec) => rec.data.msg);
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
