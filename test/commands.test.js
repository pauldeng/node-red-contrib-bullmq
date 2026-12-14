const assert = require("node:assert/strict");
const test = require("node:test");

const { dispatchCommand } = require("../lib/commands");

// Why this file still uses a fake queue: only narrow forwarding and call-order checks stay, which
// a live store cannot tell apart cheaply (the reason is on each, K2 or K4 of GOAL.md section 5).
// Every command that reaches the queue is asserted against a real backend, returned value and
// store state, in test/integration-standalone.test.js ("every msg.cmd in the dispatch switch
// behaves the same"), and every rejected message ("bullmq cmd rejects invalid input ...", "getDelayedCount
// takes the msg.timestamp bound as a Date ...") is asserted there as well.

// Records calls, so a test sees exactly which arguments reached the queue.
function createRecordingQueue(results = {}) {
  const calls = [];
  return new Proxy(
    { calls },
    {
      get(target, method) {
        if (method in target) {
          return target[method];
        }
        return async (...args) => {
          calls.push([method, ...args]);
          return results[method];
        };
      },
    },
  );
}

// K4: a real Queue.addBulk throws a TypeError on a string, so the pass-through shows only on a recording queue.
test("addBulk with a non-array payload keeps its existing pass-through behaviour", async () => {
  const queue = createRecordingQueue({ addBulk: [] });

  await dispatchCommand(queue, { cmd: "addBulk", payload: "not-an-array" });

  assert.deepEqual(queue.calls, [["addBulk", "not-an-array"]]);
});

// K4: BullMQ's retryJobs loops until nothing is left, so opts.count (the size of one batch) changes no stored state.
test("retryJobs forwards state, timestamp and count together, unchanged", async () => {
  const queue = createRecordingQueue();
  const msg = {
    cmd: "retryJobs",
    opts: { state: "failed", timestamp: 1234567, count: 5 },
  };

  await dispatchCommand(queue, msg);

  assert.deepEqual(queue.calls, [
    ["retryJobs", { state: "failed", timestamp: 1234567, count: 5 }],
  ]);
  // The caller's own options are not edited on the way through.
  assert.deepEqual(msg.opts, { state: "failed", timestamp: 1234567, count: 5 });
});

// K4: the default limit of 1000 cannot be shown live without seeding 1,001 jobs.
test("clean with no options calls queue.clean(0, 1000, 'completed')", async () => {
  const queue = createRecordingQueue({ clean: [] });

  await dispatchCommand(queue, { cmd: "clean" });

  assert.deepEqual(queue.calls, [["clean", 0, 1000, "completed"]]);
});

// K4: opts.count changes no stored state; without a state only what was given may be forwarded.
test("retryJobs forwards only the given options when no state is set", async () => {
  const queue = createRecordingQueue();
  const msg = { cmd: "retryJobs", opts: { count: 2 } };

  await dispatchCommand(queue, msg);
  await dispatchCommand(queue, { cmd: "retryJobs" });

  assert.deepEqual(queue.calls, [
    ["retryJobs", { count: 2 }],
    ["retryJobs", {}],
  ]);
  assert.deepEqual(msg.opts, { count: 2 });
});

// K4: a live grace of 10 ms cannot be told apart from 0 without fixed finish times.
test("clean forwards a subsecond grace, limit and state exactly", async () => {
  const queue = createRecordingQueue({ clean: [] });

  await dispatchCommand(queue, {
    cmd: "clean",
    grace: 10,
    limit: 20,
    state: "failed",
  });

  assert.deepEqual(queue.calls, [["clean", 10, 20, "failed"]]);
});

// K4: the exact maxJobs value; telling 6 or 8 from 7 live would need many activations.
test("getRateLimitTtl forwards msg.maxJobs as given", async () => {
  const queue = createRecordingQueue({ getRateLimitTtl: 450 });

  assert.equal(
    await dispatchCommand(queue, { cmd: "getRateLimitTtl", maxJobs: 7 }),
    450,
  );
  assert.deepEqual(queue.calls, [["getRateLimitTtl", 7]]);
});

// K4: a subsecond rate limit expires before a live read can see it.
test("rateLimit forwards a subsecond msg.duration exactly", async () => {
  const queue = createRecordingQueue();

  await dispatchCommand(queue, { cmd: "rateLimit", duration: 500 });
  assert.deepEqual(queue.calls, [["rateLimit", 500]]);
});

// K4: a live backend always returns its own version, so only a stub shows the reply is what getVersion resolves.
test("getVersion returns exactly what queue.getVersion resolves", async () => {
  const queue = createRecordingQueue({ getVersion: "x-1" });

  assert.equal(await dispatchCommand(queue, { cmd: "getVersion" }), "x-1");
});

// K2: the live test shows what is removed, not the order of the calls (schedulers, drain, then one clean per state).
test("stopAndRemoveAllJobs removes schedulers, drains, then cleans each state", async () => {
  const calls = [];
  const cleaned = {
    completed: ["c1"],
    failed: ["f1"],
    delayed: ["d1"],
    wait: ["w1"],
  };
  const queue = {
    getJobSchedulers: async (...args) => {
      calls.push(["getJobSchedulers", ...args]);
      return [{ id: "a" }, { key: "b" }];
    },
    removeJobScheduler: async (...args) => {
      calls.push(["removeJobScheduler", ...args]);
    },
    drain: async (...args) => {
      calls.push(["drain", ...args]);
    },
    clean: async (...args) => {
      calls.push(["clean", ...args]);
      return cleaned[args[2]];
    },
  };

  const result = await dispatchCommand(queue, { cmd: "stopAndRemoveAllJobs" });

  assert.deepEqual(result, {
    removedSchedulers: ["a", "b"],
    cleaned: {
      completed: ["c1"],
      failed: ["f1"],
      delayed: ["d1"],
      wait: ["w1"],
    },
  });
  assert.deepEqual(calls, [
    ["getJobSchedulers", 0, -1, true],
    ["removeJobScheduler", "a"],
    ["removeJobScheduler", "b"],
    ["drain", true],
    ["clean", 0, 0, "completed"],
    ["clean", 0, 0, "failed"],
    ["clean", 0, 0, "delayed"],
    ["clean", 0, 0, "wait"],
  ]);
});

// K5: input rejection before any I/O. The main path of dispatchCommand is live, and so is each
// diagnostic ("bullmq cmd rejects invalid input ..."); a store that stays empty would not catch a
// lookup that moved ahead of a guard, so this proves zero queue calls.
test("invalid commands are rejected before any queue call", async () => {
  const queue = createRecordingQueue();
  for (const msg of [
    { cmd: "add", jobopts: { repeat: { pattern: "*/1 * * * *" } } },
    {
      cmd: "addBulk",
      payload: [
        { name: "b", data: {}, opts: { repeat: { pattern: "* * * * *" } } },
      ],
    },
    {
      cmd: "addBulk",
      payload: [
        { name: "ok", data: {} },
        { name: "b", data: {}, opts: { repeat: { pattern: "* * * * *" } } },
      ],
    },
    { cmd: "getDelayedCount", timestamp: -1 },
    { cmd: "getDelayedCount", timestamp: new Date(NaN) },
    { cmd: "upsertJobScheduler", schedulerId: "s", repeat: "*/5 * * * *" },
    {
      cmd: "upsertJobScheduler",
      schedulerId: "s",
      repeat: { cron: "* * * * *" },
    },
    { cmd: "getJobScheduler", jobId: "legacy" },
    { cmd: "count" },
    { command: "getJobSchedulersCount" },
    { cmd: "getJob", jobid: "job-1" },
    { cmd: "setGlobalRateLimit" },
    { cmd: "removeJob" },
    { cmd: "unknown" },
  ]) {
    await assert.rejects(
      () => dispatchCommand(queue, msg),
      Error,
      JSON.stringify(msg),
    );
  }
  assert.deepEqual(queue.calls, []);
});
