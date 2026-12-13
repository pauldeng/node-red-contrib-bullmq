const assert = require("node:assert/strict");
const test = require("node:test");

const { dispatchCommand } = require("../lib/commands");

// Why this file still uses a fake queue: only the tests below stay, and each one is either an
// input rejection that throws before any queue call or a narrow forwarding check that a
// live store cannot tell apart cheaply (the reason is on each). Every command that does reach the queue
// is asserted against a real backend, returned value and store state, in
// test/integration-standalone.test.js ("every msg.cmd in the dispatch switch behaves the same").

// Records calls so a test can prove that nothing reached the queue.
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

test("rejects repeat options on add", async () => {
  const queue = createRecordingQueue();

  await assert.rejects(
    () =>
      dispatchCommand(queue, {
        cmd: "add",
        jobopts: { repeat: { pattern: "*/1 * * * *" } },
      }),
    /upsertJobScheduler/,
  );
  assert.deepEqual(queue.calls, []);
});

test("rejects a getDelayedCount timestamp that is not a whole, non-negative number of milliseconds or a Date", async () => {
  for (const timestamp of [
    "1700000000000",
    NaN,
    Infinity,
    {},
    true,
    new Date(NaN),
    1700000000000.5,
    2 ** 53,
    -1,
  ]) {
    const queue = createRecordingQueue();
    await assert.rejects(
      () => dispatchCommand(queue, { cmd: "getDelayedCount", timestamp }),
      /msg\.timestamp must be a whole number of epoch milliseconds/,
    );
    assert.deepEqual(queue.calls, []);
  }
});

// A live message cannot carry a Date (the harness sends JSON), so the conversion is checked here.
test("getDelayedCount accepts a Date from another JavaScript context", async () => {
  const queue = createRecordingQueue({ getDelayedCount: 1 });
  const date = require("node:vm").runInNewContext("new Date(1700000000000)");
  await dispatchCommand(queue, { cmd: "getDelayedCount", timestamp: date });
  assert.deepEqual(queue.calls, [["getDelayedCount", 1700000000000]]);
});

test("getDelayedCount converts a Date timestamp to milliseconds", async () => {
  const queue = createRecordingQueue({ getDelayedCount: 2 });
  const reply = await dispatchCommand(queue, {
    cmd: "getDelayedCount",
    timestamp: new Date(1700000000000),
  });
  assert.equal(reply, 2);
  assert.deepEqual(queue.calls, [["getDelayedCount", 1700000000000]]);
});

test("rejects removed scheduler repeat fields", async () => {
  for (const repeat of [
    { cron: "*/1 * * * *" },
    { pattern: "*/1 * * * *", utc: true },
  ]) {
    await assert.rejects(
      () =>
        dispatchCommand(createRecordingQueue(), {
          cmd: "upsertJobScheduler",
          schedulerId: "heartbeat",
          repeat,
          template: { name: "heartbeat" },
        }),
      /repeat\.pattern and repeat\.tz/,
    );
  }
});

test("rejects a bare scheduler cron string with migration guidance", async () => {
  await assert.rejects(
    () =>
      dispatchCommand(createRecordingQueue(), {
        cmd: "upsertJobScheduler",
        schedulerId: "heartbeat",
        repeat: "*/5 * * * *",
        template: { name: "heartbeat" },
      }),
    /msg\.repeat.*BullMQ v6 repeat options object/,
  );
});

test("rejects removed command and field aliases", async () => {
  const queue = createRecordingQueue();

  for (const [cmd, replacement] of Object.entries({
    count: "getJobSchedulersCount",
    getRepeatableJobs: "getJobSchedulers",
    getRepeatableJobByKey: "getJobScheduler",
    removeRepeatableByKey: "removeJobScheduler",
  })) {
    await assert.rejects(
      () => dispatchCommand(queue, { cmd }),
      new RegExp(`${cmd}.*${replacement}`),
    );
  }
  await assert.rejects(
    () => dispatchCommand(queue, { command: "getJobSchedulersCount" }),
    /msg\.command is not supported/,
  );
  await assert.rejects(
    () => dispatchCommand(queue, { cmd: "getJob", jobid: "job-1" }),
    /msg\.jobid is not supported/,
  );
  assert.deepEqual(queue.calls, []);
});

test("setGlobalRateLimit requires max and duration", async () => {
  await assert.rejects(
    () =>
      dispatchCommand(createRecordingQueue(), { cmd: "setGlobalRateLimit" }),
    /msg\.max and msg\.duration are required/,
  );
});

test("addBulk rejects repeat options anywhere in the batch", async () => {
  const queue = createRecordingQueue();
  const bulk = [
    { name: "a", data: {}, opts: { jobId: "a" } },
    { name: "b", data: {}, opts: { repeat: { pattern: "*/5 * * * *" } } },
  ];

  await assert.rejects(
    () => dispatchCommand(queue, { cmd: "addBulk", payload: bulk }),
    /upsertJobScheduler/,
  );
  assert.deepEqual(queue.calls, []);
});

// Fake kept: a real Queue.addBulk throws a TypeError on a string, so the pass-through is
// visible only on a recording queue.
test("addBulk with a non-array payload keeps its existing pass-through behaviour", async () => {
  const queue = createRecordingQueue({ addBulk: [] });

  await dispatchCommand(queue, { cmd: "addBulk", payload: "not-an-array" });

  assert.deepEqual(queue.calls, [["addBulk", "not-an-array"]]);
});

// Fake kept: BullMQ's retryJobs loops until nothing is left, so opts.count (the size of one
// batch) changes no stored state; state and timestamp are asserted live too.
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

// Fake kept: the default limit of 1000 cannot be shown live without seeding 1,001 jobs.
test("clean with no options calls queue.clean(0, 1000, 'completed')", async () => {
  const queue = createRecordingQueue({ clean: [] });

  await dispatchCommand(queue, { cmd: "clean" });

  assert.deepEqual(queue.calls, [["clean", 0, 1000, "completed"]]);
});

// Fake kept: BullMQ's retryJobs loops until nothing is left, so opts.count changes no stored
// state; without a state only what was given may be forwarded (BullMQ picks "failed").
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

// Fake kept: a live grace of 10 ms cannot be told apart from 0 without fixed finish times.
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

// Fake kept: the live test already shows that maxJobs is forwarded (1 versus 7). This one
// guards the EXACT value cheaply; telling 6 or 8 from 7 live would need many activations.
test("getRateLimitTtl forwards msg.maxJobs as given", async () => {
  const queue = createRecordingQueue({ getRateLimitTtl: 450 });

  assert.equal(
    await dispatchCommand(queue, { cmd: "getRateLimitTtl", maxJobs: 7 }),
    450,
  );
  assert.deepEqual(queue.calls, [["getRateLimitTtl", 7]]);
});

// Fake kept: the live test checks the rate-limit TTL, but a subsecond duration expires before
// a live read can see it, so only a stub shows the duration is forwarded exactly.
test("rateLimit forwards a subsecond msg.duration exactly", async () => {
  const queue = createRecordingQueue();

  await dispatchCommand(queue, { cmd: "rateLimit", duration: 500 });
  assert.deepEqual(queue.calls, [["rateLimit", 500]]);
});

// Fake kept: a live backend always returns its own version, so only a stub can tell the
// command returns what getVersion resolves rather than a constant.
test("getVersion returns exactly what queue.getVersion resolves", async () => {
  const queue = createRecordingQueue({ getVersion: "x-1" });

  assert.equal(await dispatchCommand(queue, { cmd: "getVersion" }), "x-1");
});

// Fake kept: the live test shows what stopAndRemoveAllJobs removes, not the order of the
// calls (schedulers first, then drain, then one unlimited clean per state).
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

test("a missing msg.jobId is rejected before any queue call", async () => {
  const queue = createRecordingQueue();

  await assert.rejects(
    () => dispatchCommand(queue, { cmd: "removeJob" }),
    /msg\.jobId is required/,
  );
  assert.deepEqual(queue.calls, []);
});

test("rejects unsupported command names", async () => {
  for (const cmd of ["unknown", "constructor"]) {
    await assert.rejects(
      () => dispatchCommand(createRecordingQueue(), { cmd }),
      /Unsupported bullmq cmd/,
    );
  }
});
