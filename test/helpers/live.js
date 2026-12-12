"use strict";

// Shared plumbing for the live Node-RED suites (integration-standalone, integration-postgres,
// integration-postgres-tls): one store and one Node-RED child per fixture key, a test wrapper
// that queues bodies per child, and the flow/request helpers every suite drives it with.
const { once } = require("node:events");
const { setTimeout: delay } = require("node:timers/promises");
const test = require("node:test");

const { catchNode, debug, httpIn } = require("./flows");
const { startNodeRed } = require("./node-red");

const SETUP_MS = 180000; // store and Node-RED child startup, including a Docker pull or build

// Resolves to `promise`'s value, or throws `message` once `ms` have passed. A promise that
// settles later is left to its owner.
async function within(promise, ms, message) {
  const expired = Symbol("expired");
  const controller = new AbortController();
  try {
    const outcome = await Promise.race([
      promise,
      delay(ms, expired, { signal: controller.signal }),
    ]);
    if (outcome === expired) {
      throw new Error(message);
    }
    return outcome;
  } finally {
    controller.abort();
  }
}

// Resolves when `promise` has settled, whatever the outcome; never rejects.
async function settled(promise) {
  try {
    await promise;
  } catch {
    // the owner of `promise` reports its failure
  }
}

const OBSERVE_MS = 10000; // deadline for the events connection to start reading
const OBSERVE_POLL_MS = 50;

const setupMessage = `fixture setup exceeded its ${SETUP_MS} ms deadline`;

// `startStore(key)` starts the store (an object with stop()) for a fixture key. The store and
// the Node-RED child start lazily, on the first test that needs them, and stop once in the
// file-level hook registered here. stop() throws if the child needed SIGKILL.
function createLiveSuite(startStore) {
  const fixtures = new Map();

  async function startFixture(key) {
    const store = await startStore(key);
    try {
      return { store, nr: await startNodeRed() };
    } catch (err) {
      await store.stop();
      throw err;
    }
  }

  function fixture(key) {
    if (!fixtures.has(key)) {
      fixtures.set(key, startFixture(key));
    }
    return fixtures.get(key);
  }

  // Each fixture tears down on its own, so a stuck one cannot keep the other up.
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
        // A hung store teardown must not hold the suite either, and must not pass silently.
        try {
          await within(
            started.store.stop(),
            60000,
            "store stop exceeded its 60000 ms deadline",
          );
        } catch (err) {
          errors.push(err);
        }
      }),
    );
    if (errors.length > 0) {
      throw errors[0];
    }
  });

  // Fixture setup is lazy, so it runs inside the first test that needs it. Setup (a Docker
  // pull or build can take up to 120 s) gets ONE overall SETUP_MS deadline on top of the body's:
  // node:test's timeout is SETUP_MS + the body deadline + a 5 s margin, and the body deadline
  // itself is enforced below, after setup succeeds, so a slow cold start never eats into a
  // body's time.
  // `options.timeout` is the body deadline (default 60 s). `body` gets { store, nr }.
  function liveTest(key, title, options, body) {
    const { timeout: bodyMs = 60000, ...testOptions } = options;
    test(
      title,
      { timeout: SETUP_MS + bodyMs + 5000, ...testOptions },
      async (t) => {
        const shared = await within(fixture(key), SETUP_MS, setupMessage);
        // node:test reports a timeout while the body can still run. Bodies on one child form a
        // queue: each is chained to the previous one before any await, so two bodies never run
        // (and deploy) at the same time, even after several timeouts.
        const previous = shared.busy;
        const run = (async () => {
          await previous;
          // This test already timed out while it waited: do not start it late.
          t.signal.throwIfAborted();
          return body({ store: shared.store, nr: shared.nr });
        })();
        shared.busy = settled(run);
        // The body deadline starts now that the fixture is up.
        await within(
          run,
          bodyMs,
          `test body exceeded its ${bodyMs} ms deadline`,
        );
      },
    );
  }

  return { liveTest };
}

// "-" keeps ids safe inside the http in URL.
const scope = (prefix) => (name) => `${prefix}-${name}`;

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
  const [rec] = await Promise.all([
    reply,
    nr.send($(`${name}-in`), { ...fields, topic }, ms),
  ]);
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

// QueueEvents.waitUntilReady() resolves when the connection is ready, NOT when its first
// stream read has reached the server, and the read starts from "now", so an event written first
// is lost. Wait for the server to show the read is live (`observer`, see
// test/helpers/stores.js, for the events node's `queue`), then add one probe and wait for the
// events node to report it: the probe proves the whole path, so the events the test asserts on
// afterwards cannot be missed. `probeOptions` and `event` choose a probe the test's own worker
// (if any) will not pick up: a delayed job emits "delayed" and stays out of every worker's way.
// `names` renames the nodes: the bullmq cmd node that adds the probe (through(), default "cmd"),
// the bullmq events node ("events") and its debug node ("events-out").
async function proveEventsLive(
  $,
  nr,
  probeOptions,
  event,
  { observer, queue, cmd = "cmd", events = "events", out = "events-out" },
) {
  try {
    await nr.waitFor(
      "status",
      (s, rec) => rec.id === $(events) && s.text === "connected",
    );
    const deadline = AbortSignal.timeout(OBSERVE_MS);
    while (!(await observer.isLive(queue))) {
      deadline.throwIfAborted();
      // allow-timer: the protocol has no event for "the blocking read reached the server", so
      // poll the server's own view of it every OBSERVE_POLL_MS, up to the deadline above
      await delay(OBSERVE_POLL_MS, undefined, { signal: deadline });
    }
  } catch (err) {
    if (err.name === "AbortError" || err.name === "TimeoutError") {
      throw new Error(
        `the events connection for ${queue} never started reading`,
      );
    }
    throw err;
  } finally {
    await observer.close();
  }
  // Armed before the probe is added, with a cursor taken first: only an event after this
  // probe counts, and the add's own round trip is inside the window.
  const jobId = "probe";
  await Promise.all([
    nr.waitFor(
      "debug",
      (d) =>
        d.id === $(out) &&
        d.msg.topic === event &&
        String(d.msg.payload.jobId) === jobId,
      { ms: 10000, after: nr.mark() },
    ),
    request(nr, $, cmd, {
      cmd: "add",
      payload: "events probe",
      jobopts: { jobId, ...probeOptions },
    }),
  ]);
}

// Closes a startup window on both record streams. Status and debug records arrive over /comms,
// log lines over the child's stdout pipe, so a record on one stream can overtake an earlier
// record on the other. The flow's `fence(id)` node writes a warn-level log line and a debug
// record for one token; each stream is in order, so every record either stream carried before
// its marker precedes the returned seq. Count records with `nr.history(after, seq)`.
let fences = 0;
async function logFence(nr, id, ms = 10000) {
  const token = `${process.pid}-${++fences}`;
  const onLog = nr.waitFor("log", (l) => l.includes(`fence:${token}`), { ms });
  const onComms = nr.waitFor(
    "debug",
    (d) => d.id === `${id}-debug` && d.msg?.payload === token,
    { ms },
  );
  const [[log, comms]] = await Promise.all([
    Promise.all([onLog, onComms]),
    nr.send(id, { payload: token }, ms),
  ]);
  return Math.max(log.seq, comms.seq);
}

// The next recorded OpenTelemetry span or metric point after cursor `after` that `match`
// accepts. test/helpers/otel-recorder.js, preloaded into the child, writes each as an "otel:"
// stdout line.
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

module.exports = {
  otel,
  SETUP_MS,
  logFence,
  proveEventsLive,
  setupMessage,
  within,
  collect,
  createLiveSuite,
  request,
  scope,
  through,
};
