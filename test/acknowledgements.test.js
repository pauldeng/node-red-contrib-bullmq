const assert = require("node:assert/strict");
const { EventEmitter, getEventListeners, once } = require("node:events");
const { setTimeout: sleep } = require("node:timers/promises");
const test = require("node:test");

const {
  AcknowledgementRegistry,
  parseAckTimeoutMs,
} = require("../lib/acknowledgements");
const registerBullMQNodes = require("../bull-queue");

function context(overrides = {}) {
  return {
    job: { id: "job-1" },
    queue: {},
    queueName: "testcasts",
    runNodeId: "run-1",
    ...overrides,
  };
}

// K5: pure acknowledgement registry state machine.
test("resolves the waiter with the completion value", async () => {
  const registry = new AcknowledgementRegistry();
  const { entry } = registry.create(context(), 0);

  const settled = entry.wait();
  entry.complete({ ok: true });

  assert.deepEqual(await settled, { ok: true });
});

// K5: pure acknowledgement registry state machine.
test("rejects the waiter when the job fails", async () => {
  const registry = new AcknowledgementRegistry();
  const { entry } = registry.create(context(), 0);

  const settled = entry.wait();
  entry.fail(new Error("boom"));

  await assert.rejects(settled, /boom/);
});

// K5: pure acknowledgement registry state machine.
test("returns a completion that happened before waiting", async () => {
  const registry = new AcknowledgementRegistry();
  const { entry } = registry.create(context(), 0);

  entry.complete({ ok: true });

  assert.deepEqual(
    await Promise.race([entry.wait(), sleep(25, "missed settlement")]),
    { ok: true },
  );
});

// K5: pure acknowledgement registry state machine.
test("throws a failure that happened before waiting", async () => {
  const registry = new AcknowledgementRegistry();
  const { entry } = registry.create(context(), 0);

  entry.fail(new Error("boom"));

  await assert.rejects(
    Promise.race([entry.wait(), sleep(25, "missed settlement")]),
    /boom/,
  );
});

// K5: pure acknowledgement registry state machine.
test("removes the entry from the registry after completion", async () => {
  const registry = new AcknowledgementRegistry();
  const { ackId, entry } = registry.create(context(), 0);

  assert.equal(registry.entries.size, 1);

  const settled = entry.wait();
  entry.complete("done");
  await settled;

  assert.equal(
    registry.entries.size,
    0,
    "settled acknowledgements must not stay in the registry",
  );
  assert.throws(() => registry.get(ackId), /Missing, stale/);
});

// K5: pure acknowledgement registry state machine.
test("removes the entry from the registry after failure", async () => {
  const registry = new AcknowledgementRegistry();
  const { entry } = registry.create(context(), 0);

  const settled = entry.wait();
  entry.fail(new Error("nope"));
  await assert.rejects(settled);

  assert.equal(registry.entries.size, 0);
});

// K5: pure acknowledgement registry state machine.
test("removes the entry from the registry after a timeout", async () => {
  const registry = new AcknowledgementRegistry();
  const { entry } = registry.create(context(), 10);

  await assert.rejects(entry.wait(), /timed out/);
  assert.equal(registry.entries.size, 0);
});

// K5: pure acknowledgement registry state machine.
test("rejectByRunNode settles and drops every entry for that run node", async () => {
  const registry = new AcknowledgementRegistry();
  const first = registry.create(context({ job: { id: "a" } }), 0);
  const second = registry.create(context({ job: { id: "b" } }), 0);
  const other = registry.create(
    context({ runNodeId: "run-2", job: { id: "c" } }),
    0,
  );

  const firstWait = first.entry.wait();
  const secondWait = second.entry.wait();

  registry.rejectByRunNode("run-1", new Error("closed"));

  await assert.rejects(firstWait, /closed/);
  await assert.rejects(secondWait, /closed/);
  assert.equal(registry.entries.size, 1, "entries for other run nodes remain");
  assert.equal(registry.get(other.ackId), other.entry);

  // Settle the survivor so the test leaves no dangling waiter.
  const otherWait = other.entry.wait();
  other.entry.complete("ok");
  await otherWait;
  assert.equal(registry.entries.size, 0);
});

// K2: the 5-minute default cannot be waited out live, so it is not forced there.
// K5: a terminal transition claims the acknowledgement before it awaits the backend.
test("a second action is rejected while a transition is in flight", async () => {
  const registry = new AcknowledgementRegistry();
  const { ackId, entry } = registry.create(context(), 0);
  const gate = new EventEmitter();
  await Promise.all([
    assert.rejects(entry.wait(), /moved/),
    entry.transition(() => once(gate, "go"), new Error("moved")),
    (async () => {
      assert.throws(() => registry.get(ackId), /already being settled/);
      gate.emit("go");
    })(),
  ]);
});

// K5: a timeout during a transition settles at once, and a late backend failure changes nothing.
test("a timeout during a transition keeps its failure", async () => {
  const registry = new AcknowledgementRegistry();
  // The real timer fires while the backend call is still pending.
  const { ackId, entry } = registry.create(context(), 5);
  const gate = new EventEmitter();
  await Promise.all([
    assert.rejects(
      entry.transition(async () => {
        const [err] = await once(gate, "fail");
        throw err;
      }, new Error("moved")),
      /backend down/,
    ),
    (async () => {
      await assert.rejects(entry.wait(), /timed out after 5ms/);
      gate.emit("fail", new Error("backend down"));
    })(),
  ]);
  assert.throws(() => registry.get(ackId), /already-settled/);
});

// K5: a failed transition releases its claim, so the job can still be settled.
test("a rejected transition releases the acknowledgement", async () => {
  const registry = new AcknowledgementRegistry();
  const { ackId, entry } = registry.create(context(), 0);
  const settled = entry.wait();

  await assert.rejects(
    entry.transition(async () => {
      throw new Error("backend down");
    }, new Error("moved")),
    /backend down/,
  );
  registry.get(ackId).complete("done");
  assert.equal(await settled, "done");
});

test("parseAckTimeoutMs defaults empty, non-numeric, and negative values", () => {
  assert.equal(parseAckTimeoutMs(undefined), 300000);
  assert.equal(parseAckTimeoutMs(null), 300000);
  assert.equal(parseAckTimeoutMs(""), 300000);
  assert.equal(parseAckTimeoutMs("abc"), 300000);
  assert.equal(parseAckTimeoutMs(-5), 300000);
  assert.equal(parseAckTimeoutMs(undefined, 1000), 1000);
});

// K2: a timeout that never fires cannot be observed live without waiting for ever.
test("parseAckTimeoutMs keeps 0 so the timeout can be disabled", () => {
  assert.equal(parseAckTimeoutMs(0), 0);
  assert.equal(parseAckTimeoutMs("0"), 0);
});

// K5: pure acknowledgement registry state machine.
test("an ack timeout of 0 never settles on its own", async () => {
  const registry = new AcknowledgementRegistry();
  const { entry } = registry.create(context(), parseAckTimeoutMs(0));

  let settledValue;
  let settled = false;
  const waiter = (async () => {
    settledValue = await entry.wait();
    settled = true;
  })();

  await sleep(30); // allow-timer: proves a negative, that a 0 timeout never settles within a window
  assert.equal(settled, false, "a 0 timeout must wait indefinitely");
  assert.equal(registry.entries.size, 1);

  // Complete it so the test leaves no pending waiter.
  entry.complete("done");
  await waiter;
  assert.equal(settledValue, "done");
});

// K5: pure acknowledgement registry state machine.
test("create returns unique ack ids", () => {
  const registry = new AcknowledgementRegistry();
  const a = registry.create(context(), 0);
  const b = registry.create(context(), 0);
  assert.notEqual(a.ackId, b.ackId);
  // An ack id is the only credential for a job's lock: it is a random UUID, not a guessable string.
  assert.match(
    a.ackId,
    /^[\da-f]{8}-[\da-f]{4}-4[\da-f]{3}-[89ab][\da-f]{3}-[\da-f]{12}$/,
  );
});

// K5: pure acknowledgement registry state machine.
test("does not leak entries under repeated completion", async () => {
  const registry = new AcknowledgementRegistry();

  for (let i = 0; i < 100; i += 1) {
    const { entry } = registry.create(context({ job: { id: `job-${i}` } }), 0);
    const settled = entry.wait();
    entry.complete(i);
    await settled;
  }

  // No settling delay to wait out: the registry's own "settled" listener
  // deletes the entry inside settle(), so awaiting each wait() above is
  // already proof that cleanup has run.
  assert.equal(registry.entries.size, 0);
});

// --- BullMQ v6 worker cancellation -----------------------------------------

// K5: pure acknowledgement registry state machine.
test("aborting the tracked signal rejects the acknowledgement with the abort reason and removes the entry", async () => {
  const registry = new AcknowledgementRegistry();
  const controller = new AbortController();
  const { ackId, entry } = registry.create(
    context({ signal: controller.signal }),
    0,
  );

  const waiter = entry.wait();
  controller.abort("cancelled by operator");

  await assert.rejects(waiter, /cancelled by operator/);
  assert.equal(registry.entries.size, 0);
  assert.throws(() => registry.get(ackId), /Missing, stale/);
});

// K5: pure acknowledgement registry state machine.
test("settling removes the abort listener so completion never leaks a listener on the signal", async () => {
  const registry = new AcknowledgementRegistry();
  const controller = new AbortController();
  const { entry } = registry.create(context({ signal: controller.signal }), 0);

  assert.equal(getEventListeners(controller.signal, "abort").length, 1);

  const settled = entry.wait();
  entry.complete("done");
  await settled;

  assert.equal(getEventListeners(controller.signal, "abort").length, 0);
});

// K5: pure acknowledgement registry state machine.
test("a completion that lands before a late abort wins the race", async () => {
  const registry = new AcknowledgementRegistry();
  const controller = new AbortController();
  const { entry } = registry.create(context({ signal: controller.signal }), 0);

  const waiter = entry.wait();
  entry.complete("done-first");
  controller.abort("too-late");

  assert.equal(await waiter, "done-first");
});

// --- "bullmq job" cancelJob, the lock token and terminal-action output, wired through bull-queue.js ---
// Everything else the bullmq job node does is covered live (test/integration-standalone.test.js).

// A worker whose cancelJob finds no cancellable processor.
const worker = { cancelJob: () => false, cancelAllJobs() {}, on() {} };

function createRED(getQueueConfig) {
  const registered = new Map();
  return {
    registered,
    nodes: {
      createNode(node) {
        Object.setPrototypeOf(node, EventEmitter.prototype);
        EventEmitter.call(node);
        node.id = "run-1";
        node.status = () => {};
        node.error = () => {};
        node.send = () => {};
      },
      getNode: () => getQueueConfig(),
      registerType(type, constructor) {
        registered.set(type, { constructor });
      },
    },
  };
}

// One "bullmq run" (manual mode) and one "bullmq job" node sharing the registry that
// registerBullMQNodes(RED) closes over.
function setupHarness() {
  let processor;
  const queueConfig = {
    config: { queueName: "cancelcasts" },
    register() {},
    createWorker(p) {
      processor = p;
      return worker;
    },
    getQueue: () => ({ async rateLimit() {} }),
    async releaseResource() {},
    deregister(node, done) {
      done();
    },
  };
  const RED = createRED(() => queueConfig);
  registerBullMQNodes(RED);

  const runNode = {};
  RED.registered.get("bullmq run").constructor.call(runNode, {
    queue: "queue",
    completionMode: "manual",
    ackTimeout: 0,
  });
  const sent = [];
  runNode.send = (msg) => sent.push(msg);

  const jobNode = {};
  RED.registered.get("bullmq job").constructor.call(jobNode, {});

  function runJob(jobId, jobOverrides = {}) {
    const resultPromise = processor(
      { id: jobId, ...jobOverrides },
      "lock-token",
      new AbortController().signal,
    );
    return { ackId: sent.at(-1).bull.ackId, resultPromise };
  }

  // Finishes when the bullmq job node calls its `done` callback. Captures both send paths.
  async function dispatch(msg) {
    const outputs = [];
    jobNode.send = (m) => outputs.push(m);
    const finished = new EventEmitter();
    const [[doneErr]] = await Promise.all([
      once(finished, "done"),
      jobNode.emit(
        "input",
        msg,
        (m) => outputs.push(m),
        (err) => finished.emit("done", err),
      ),
    ]);
    return { outputs, doneErr };
  }

  return { runJob, dispatch };
}

// K2: a live store cannot force BullMQ's cancelJob to return false.
test("cancelJob treats a false result from BullMQ as an error and keeps the acknowledgement usable", async () => {
  const harness = setupHarness();
  const { ackId, resultPromise } = harness.runJob("job-1");

  const result = await harness.dispatch({ cmd: "cancelJob", bull: { ackId } });

  assert.match(
    String(result.doneErr && result.doneErr.message),
    /no cancellable processor/,
  );

  await harness.dispatch({ cmd: "complete", bull: { ackId }, payload: "done" });
  assert.equal(await resultPromise, "done");
});

// K2: the live job-action test checks store effects only, so it cannot prove that a terminal action sends nothing.
test("fail, failUnrecoverable and rateLimit finish without an output message", async () => {
  for (const cmd of ["fail", "failUnrecoverable", "rateLimit"]) {
    const harness = setupHarness();
    const { ackId, resultPromise } = harness.runJob("job-1");
    const result = await harness.dispatch({
      cmd,
      bull: { ackId },
      payload: "x",
    });
    await assert.rejects(resultPromise);
    assert.equal(result.outputs.length, 0, `${cmd} sent a message`);
    assert.equal(result.doneErr, undefined, `${cmd} reported an error`);
  }
});

// K2: the live lock token is not readable from both stores, so a known token proves it is
// never serialized into a message.
test("the lock token never reaches a Node-RED message", async () => {
  const harness = setupHarness();
  const { ackId, resultPromise } = harness.runJob("job-1", {
    async moveToWait() {
      return 1;
    },
    async updateData() {},
  });

  const update = await harness.dispatch({
    cmd: "updateData",
    payload: { step: 1 },
    bull: { ackId },
  });
  const wait = await harness.dispatch({ cmd: "moveToWait", bull: { ackId } });
  await assert.rejects(resultPromise, (err) => err.name === "WaitingError");

  for (const msg of [...update.outputs, ...wait.outputs]) {
    assert.doesNotMatch(
      JSON.stringify(msg),
      /lock-token/,
      "a lock token must never be serialized into a message",
    );
  }
});
