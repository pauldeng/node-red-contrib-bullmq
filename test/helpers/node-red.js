"use strict";

// Real Node-RED child process observed only through the admin API and the editor /comms
// websocket. Rules: async/await only and no sleeps or polls; timers exist only as
// AbortSignal deadlines. Every /comms message and log line is recorded with a sequence number,
// so waitFor() checks history after a cursor first and live events second.
// `nodeArgs`: extra node flags for the child (for example --expose-gc, --cpu-prof).
// Coverage: the child inherits process.env, so NODE_V8_COVERAGE collects bull-queue.js and lib/.
// V8 writes coverage only on a normal exit, so stop() sends SIGTERM and throws if it needed SIGKILL.
// /comms batches records for about 50 ms, so a record can arrive after mark() although Node-RED
// emitted it before. Give every node a unique id in each test, and use waitFor's `sequence`
// option to require an intervening record (for example "disconnected" before "connected").
const { spawn } = require("node:child_process");
const { EventEmitter, on, once } = require("node:events");
const { createInterface } = require("node:readline");
const { mkdtemp, rm, writeFile } = require("node:fs/promises");
const os = require("node:os");
const path = require("node:path");
const { stripVTControlCharacters } = require("node:util");

const PACKAGE_DIR = path.resolve(__dirname, "..", "..");

// The Debug node sends objects as JSON text (see encodeObject in @node-red/util). Decode only the
// exact formats that are JSON; keep lossy ones (buffer hex, Map/Set wrappers, class instances
// shown as "[object Object]") as they are. A parse failure never throws here: the raw string
// stays in `msg` and `decodeError` is set, and waitFor() throws it when it reaches the record.
function decodeDebug(data) {
  const format = String(data.format ?? "");
  try {
    if (format === "number") {
      return { ...data, msg: Number(data.msg) };
    }
    if (format === "boolean") {
      return { ...data, msg: data.msg === "true" };
    }
    if (format === "null") {
      return { ...data, msg: null };
    }
    if (format === "undefined") {
      return { ...data, msg: undefined };
    }
    const json =
      format === "Object" ||
      format === "error" ||
      format === "map" ||
      /^(array|set|(?:Int|Uint|Float|BigInt|BigUint)\d+(?:Clamped)?Array)\[\d+\]$/.test(
        format,
      ) ||
      /Error$/.test(format);
    return json && typeof data.msg === "string"
      ? { ...data, msg: JSON.parse(data.msg) }
      : data;
  } catch (err) {
    return { ...data, decodeError: `cannot decode ${format}: ${err.message}` };
  }
}

async function startNodeRed({
  settings = {},
  timeoutMs = 30_000,
  log = false,
  nodeArgs = [],
} = {}) {
  const userDir = await mkdtemp(path.join(os.tmpdir(), "nr-bullmq-test-"));
  const bus = new EventEmitter();
  const records = [];
  let child;
  let ws;
  let exited = false;
  let state = "running"; // "running" -> "stopping" -> "stopped"; the bus emits "stopped"
  let forced = false; // stop() needed SIGKILL
  let sentSignal; // the signal stop() sent
  let exitInfo; // { code, signal } of the child
  let earlyExit = false; // the child exited before stop() was called
  let deploying = false;
  const stopping = new AbortController(); // aborts every active waitFor() when stop() begins
  // The cursor that deploy() took before its POST. waitFor() starts there by default, so a
  // record from an earlier test in the same Node-RED process never matches.
  let deployCursor = 0;

  const record = (kind, id, data) => {
    const rec = { seq: records.length + 1, kind, id, data };
    records.push(rec);
    bus.emit("record", rec);
  };
  const mark = () => records.length;
  // The records between two cursors (`until` defaults to now): for "nothing arrived" checks.
  const history = (after = 0, until = records.length) =>
    records.slice(after, until);
  const tail = () =>
    records
      .filter((r) => r.kind === "log")
      .slice(-10)
      .map((r) => r.data)
      .join("\n");

  // kind: "debug" | "status" | "deploy" | "log" | "error" (error = log lines at [error] level).
  // predicate(data, rec) gets the decoded payload (the line for logs); rec.id is the node id
  // for status records. Resolves to the matching record. Options: `after` (cursor, default the
  // last successful deploy), `ms` (deadline), `sequence` (predicates of the same kind that must
  // each match, in order, before `predicate` is accepted).
  const waitFor = async (
    kind,
    predicate = () => true,
    { after = deployCursor, ms = timeoutMs, sequence = [] } = {},
  ) => {
    const signal = AbortSignal.any([AbortSignal.timeout(ms), stopping.signal]);
    const matches = (rec, test) =>
      (rec.kind === kind ||
        (kind === "error" &&
          rec.kind === "log" &&
          /\[error\]/.test(rec.data))) &&
      test(rec.data, rec);
    let step = 0;
    const accept = (rec) => {
      if (step < sequence.length) {
        step += matches(rec, sequence[step]) ? 1 : 0;
        return false;
      }
      const hit = matches(rec, predicate);
      // Surface a decode failure only for the record the predicate selected.
      if (hit && rec.kind === "debug" && rec.data.decodeError) {
        throw new Error(rec.data.decodeError);
      }
      return hit;
    };
    const live = on(bus, "record", { signal }); // created first: nothing is missed
    try {
      if (exited) {
        throw new Error("Node-RED exited\n" + tail());
      }
      const seen = records.length;
      const hit = records.slice(after, seen).find(accept);
      if (hit) {
        return hit;
      }
      for await (const [rec] of live) {
        if (rec.seq > seen && accept(rec)) {
          return rec;
        }
      }
    } catch (err) {
      if (err.name === "AbortError" && stopping.signal.aborted) {
        throw new Error(`Node-RED stopped while waiting for ${kind}`);
      }
      if (err.name === "AbortError") {
        throw new Error(
          `timed out after ${ms} ms waiting for ${kind}\nlast logs:\n${tail()}`,
        );
      }
      throw err;
    } finally {
      await live.return(); // detach the listener on every path
    }
  };

  // Sends `signalName` to the child and waits up to `ms` for its exit. The iterator exists
  // before the kill, so the event cannot be missed. Returns false on the deadline.
  const exitWithin = async (signalName, ms) => {
    const exits = on(child, "exit", { signal: AbortSignal.timeout(ms) });
    try {
      sentSignal = signalName;
      child.kill(signalName);
      for await (const _ of exits) {
        return true;
      }
    } catch (err) {
      if (err.name !== "AbortError") {
        throw err;
      }
    } finally {
      await exits.return();
    }
    return false;
  };

  // Idempotent. A second caller waits for the first with the "stopped" event. Active waitFor()
  // calls end at once. Throws after the cleanup if the child needed SIGKILL: a killed child
  // writes no coverage.
  const stop = async () => {
    if (state === "stopping") {
      await once(bus, "stopped", { signal: AbortSignal.timeout(40_000) });
    } else if (state === "running") {
      state = "stopping";
      earlyExit = exited && exitInfo !== undefined;
      stopping.abort();
      try {
        ws?.close();
        if (child && !exited) {
          // Node-RED waits up to 15 s for nodes to close; allow 20 s before SIGKILL.
          if (!(await exitWithin("SIGTERM", 20_000))) {
            forced = true;
            await exitWithin("SIGKILL", 5_000);
          }
        }
      } finally {
        await rm(userDir, { recursive: true, force: true });
        state = "stopped";
        bus.emit("stopped");
      }
    }
    if (forced) {
      throw new Error(
        "Node-RED ignored SIGTERM and was killed; its coverage is lost",
      );
    }
    // A clean stop exits with 0, or by the signal stop() sent. Anything else is a crash.
    const badSignal = exitInfo?.signal && exitInfo.signal !== sentSignal;
    if (
      earlyExit ||
      badSignal ||
      (exitInfo && exitInfo.code !== null && exitInfo.code !== 0)
    ) {
      throw new Error(
        `Node-RED exited unexpectedly (${exitInfo.code ?? exitInfo.signal})\n${tail()}`,
      );
    }
  };

  try {
    const settingsFile = path.join(userDir, "settings.js");
    await writeFile(
      settingsFile,
      `module.exports = ${JSON.stringify({
        uiPort: 0,
        uiHost: "127.0.0.1",
        userDir,
        flowFile: "flows.json",
        credentialSecret: "test-secret",
        nodesDir: [PACKAGE_DIR],
        editorTheme: { tours: false, projects: { enabled: false } },
        telemetry: { enabled: false },
        functionExternalModules: true,
        // Debug records carry whole replies (addBulk, Prometheus metrics): do not truncate them.
        debugMaxLength: 1_000_000,
        logging: { console: { level: "info", metrics: false, audit: false } },
        // The console logger prints an error object's stack only when verbose: a stack a node
        // reports must reach the log lines that tests check.
        verbose: true,
        ...settings,
      })};\n`,
    );
    child = spawn(
      process.execPath,
      [
        ...nodeArgs,
        require.resolve("node-red/red.js"),
        "-u",
        userDir,
        "-s",
        settingsFile,
      ],
      // env inherited for NODE_V8_COVERAGE, without libpq's PG* variables: the `pg` driver reads
      // them (an exported PGSSLMODE turns on TLS), and a flow must get only its deployed settings.
      { stdio: ["ignore", "pipe", "pipe"], env: childEnv() },
    );
    child.on("error", (err) => {
      exited = true; // spawn failed: no "exit" event follows
      if (bus.listenerCount("error") > 0) {
        bus.emit("error", err);
      }
    });
    child.on("exit", (code, signal) => {
      exited = true;
      exitInfo = { code, signal };
      if (state === "running" && bus.listenerCount("error") > 0) {
        bus.emit(
          "error",
          new Error(`Node-RED exited (${code ?? signal})\n${tail()}`),
        );
      }
    });
    for (const stream of [child.stdout, child.stderr]) {
      createInterface({ input: stream }).on("line", (line) => {
        if (log) {
          console.log(`[node-red] ${line}`);
        }
        // Plain text, so a FORCE_COLOR escape before a level or a stack frame cannot hide it.
        record("log", undefined, stripVTControlCharacters(line));
      });
    }

    const listening = await waitFor("log", (l) =>
      /Server now running at http/.test(l),
    );
    const base = new URL(listening.data.match(/https?:\/\/\S+/)[0]).origin;
    await waitFor("log", (l) => /Started flows/.test(l));

    ws = new WebSocket(`ws://127.0.0.1:${new URL(base).port}/comms`);
    ws.addEventListener("message", (ev) => {
      const items = JSON.parse(ev.data);
      for (const { topic, data } of Array.isArray(items) ? items : [items]) {
        if (topic === "debug") {
          record("debug", data.id, decodeDebug(data));
        } else if (topic === "notification/runtime-deploy") {
          record("deploy", undefined, data);
        } else if (topic?.startsWith("status/")) {
          record("status", topic.slice(7), data);
        }
      }
    });
    await once(ws, "open", { signal: AbortSignal.timeout(timeoutMs) });
    for (const topic of ["debug", "status/#", "notification/runtime-deploy"]) {
      ws.send(JSON.stringify({ subscribe: topic }));
    }
    // Node-RED replays the retained startup revision on subscribe. Take it now, so a later
    // deploy() cannot mistake it for its own.
    await waitFor("deploy");

    const api = async (method, route, body, headers = {}, ms = timeoutMs) => {
      const res = await fetch(base + route, {
        method,
        headers: { "content-type": "application/json", ...headers },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(ms),
      });
      if (!res.ok) {
        throw new Error(
          `${method} ${route} -> ${res.status} ${await res.text()}`,
        );
      }
      return res.headers.get("content-type")?.includes("json")
        ? res.json()
        : res.text();
    };
    // One deploy at a time: overlapping calls reject. Done when, after the POST, Node-RED logs
    // that the flows started AND announces the revision that POST /flows returned. Missing node
    // types fail fast: Node-RED then announces the revision without starting the flows.
    const STARTED = /Started (flows|modified flows|modified nodes)/;
    const MISSING =
      /Waiting for missing types to be registered|Missing node modules:|Failed to load external modules required by this flow/;
    const deploy = async (flows, type = "full") => {
      if (deploying) {
        throw new Error(
          "deploy() is already running; await it before the next call",
        );
      }
      deploying = true;
      try {
        const after = mark();
        // Credentials travel in the top-level map of the v2 body, never in the flow array: a
        // per-node credentials value is not a credential store entry, and Node-RED keeps a
        // stored value for a "__PWRD__" placeholder, so it could be silently dropped.
        const credentials = {};
        const plain = flows.map(({ credentials: own, ...node }) => {
          if (own !== undefined) {
            credentials[node.id] = own;
          }
          return node;
        });
        const { rev } = await api(
          "POST",
          "/flows",
          { flows: plain, credentials },
          {
            "Node-RED-Deployment-Type": type,
            "Node-RED-API-Version": "v2", // v2 returns { rev }
          },
        );
        const log = await waitFor(
          "log",
          (l) => STARTED.test(l) || MISSING.test(l),
          { after },
        );
        if (MISSING.test(log.data)) {
          throw new Error(`deploy failed: ${log.data}`);
        }
        await waitFor("deploy", (d) => d.revision === rev, { after });
        deployCursor = after;
      } finally {
        deploying = false;
      }
    };
    const inject = (nodeId) => api("POST", `/inject/${nodeId}`);
    // Sends `msg` (a JSON object) into the flow through the httpIn(id) builder of
    // test/helpers/flows.js. Resolves when Node-RED has accepted it, not when the flow is done.
    // `ms`: deadline for the HTTP request (default: the harness timeout).
    const send = (id, msg, ms) => api("POST", `/in/${id}`, msg, {}, ms);

    return {
      base,
      userDir,
      api,
      deploy,
      inject,
      send,
      mark,
      history,
      waitFor,
      stop,
    };
  } catch (err) {
    try {
      await stop();
    } catch {
      // the startup error is the one to report
    }
    throw err;
  }
}

// The child's environment: ours, minus anything that could carry a secret or configure a
// connection. libpq's PG* variables are read by the `pg` driver (an exported PGSSLMODE turns on
// TLS); BULLMQ_* and MEMORYDB_* hold the deployment tests' settings and passwords; and any name
// mentioning PASSWORD, SECRET or TOKEN is dropped on principle. A flow gets only its deployed
// settings, and a child process listing (NODE_DEBUG=child_process) shows none of them.
function childEnv(env = process.env) {
  return Object.fromEntries(
    Object.entries(env).filter(
      ([name]) =>
        !/^(PG|BULLMQ_|MEMORYDB_)/.test(name) &&
        // Debug output (ioredis writes AUTH arguments under DEBUG) is captured in log lines.
        !["DEBUG", "NODE_DEBUG"].includes(name) &&
        !/PASSWORD|SECRET|TOKEN/i.test(name),
    ),
  );
}

module.exports = { childEnv, startNodeRed };
