"use strict";

// Local profiling of the hot paths in bull-queue.js and lib/ (not part of CI): `npm run profile`.
// A real Node-RED child runs add -> manual worker -> job complete; this driver sends the load.
// Waits are events: the flow answers GET /wait?n=N when N jobs have completed.
// Environment: PROFILE_BACKENDS (redis,postgres), PROFILE_MODES (cpu,memory), PROFILE_WARMUP
// (2000), PROFILE_LOAD (20000), PROFILE_INFLIGHT (32), PROFILE_OUT (default: a new temp dir).
const { once } = require("node:events");
const fs = require("node:fs");
const http = require("node:http");
const os = require("node:os");
const path = require("node:path");
const { setTimeout: delay } = require("node:timers/promises");
const { fileURLToPath } = require("node:url");

const { flow } = require("../test/helpers/flows");
const { startNodeRed } = require("../test/helpers/node-red");
const {
  POSTGRES_ADAPTER,
  REDIS_ADAPTER,
  removeContainer,
} = require("../test/helpers/stores");

const PACKAGE_DIR = path.resolve(__dirname, "..");
const WARMUP = Number(process.env.PROFILE_WARMUP ?? 2000);
const LOAD = Number(process.env.PROFILE_LOAD ?? 20000);
const INFLIGHT = Number(process.env.PROFILE_INFLIGHT ?? 32);
const DRAIN_MS = 10 * 60 * 1000;
const QUEUE = "profilecasts";
const OUT =
  process.env.PROFILE_OUT ?? fs.mkdtempSync(path.join(os.tmpdir(), "profile-"));
const ADAPTERS = { redis: REDIS_ADAPTER, postgres: POSTGRES_ADAPTER };
const active = new Set(); // cleanups of the runs in progress
const failures = [];

// --- The flow ---------------------------------------------------------------------------------

// One function node counts completed jobs (at the `bullmq job` output) and parks GET /wait.
const STATE_FUNC = `
let st = context.get("st");
if (!st) { st = { ids: new Set(), waiters: [] }; context.set("st", st); }
if (!msg.req) {
  if (msg.topic === "completed") return null;
  st.ids.add(msg.bull.ackId);
  const ready = st.waiters.filter((w) => w.n <= st.ids.size);
  st.waiters = st.waiters.filter((w) => w.n > st.ids.size);
  if (ready.length) {
    node.send([ready.map((w) => { w.msg.payload = { count: st.ids.size }; return w.msg; })]);
  }
  return null;
}
const route = msg.req.path;
if (route === "/reset") {
  st.ids = new Set();
  msg.payload = { count: 0 };
} else if (route === "/wait") {
  const n = Number(msg.req.query.n);
  if (st.ids.size < n) { st.waiters.push({ n, msg }); return null; }
  msg.payload = { count: st.ids.size };
} else {
  msg.payload = { us: String(proc.hrtime.bigint() / 1000n) };
}
return msg;
`;

function profileFlow(adapter, store) {
  const httpIn = (id, url, method, wires) => ({
    id,
    type: "http in",
    url,
    method,
    wires: [wires],
  });
  const fn = (id, func, wires, extra = {}) => ({
    id,
    type: "function",
    outputs: 1,
    func,
    wires: [wires],
    ...extra,
  });
  return flow(
    {
      ...adapter.queueConfig("queue", QUEUE, store),
      credentials: adapter.credentials(store).queue,
    },
    httpIn("load-in", "/load", "post", ["load-prep"]),
    fn("load-prep", "msg.jobopts = { removeOnComplete: true }; return msg;", [
      "cmd",
    ]),
    { id: "cmd", type: "bullmq cmd", queue: "queue", wires: [["ok"]] },
    fn("ok", "msg.payload = { ok: true }; return msg;", ["load-res"]),
    { id: "load-res", type: "http response", statusCode: "200", wires: [] },
    {
      id: "events",
      type: "bullmq events",
      queue: "queue",
      events: "completed",
      wires: [["state"]],
    },
    {
      id: "run",
      type: "bullmq run",
      queue: "queue",
      completionMode: "manual",
      ackTimeout: 300000,
      concurrency: 10,
      wires: [["job"]],
    },
    { id: "job", type: "bullmq job", action: "complete", wires: [["state"]] },
    ...["wait", "clock"].map((r) =>
      httpIn(`in-${r}`, `/${r}`, "get", ["state"]),
    ),
    httpIn("in-reset", "/reset", "post", ["state"]),
    {
      ...fn("state", STATE_FUNC, ["state-res"]),
      libs: [{ var: "proc", module: "node:process" }],
    },
    { id: "state-res", type: "http response", statusCode: "200", wires: [] },
  );
}

// --- Driver -----------------------------------------------------------------------------------

async function call(nr, method, route, body) {
  const res = await fetch(nr.base + route, {
    method,
    headers: { "content-type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(DRAIN_MS),
  });
  if (!res.ok) {
    throw new Error(`${method} ${route} -> ${res.status} ${await res.text()}`);
  }
  return res.json();
}

// A long poll over node:http (fetch gives up after 300 s without headers). Node's server closes
// a request without a response after 300 s, so the poll is re-armed when that happens.
async function waitCount(nr, n) {
  const deadline = AbortSignal.timeout(DRAIN_MS);
  for (;;) {
    const req = http.get(`${nr.base}/wait?n=${n}`, { signal: deadline });
    req.on("error", () => {});
    try {
      const [res] = await once(req, "response", { signal: deadline });
      res.setEncoding("utf8");
      let body = "";
      for await (const chunk of res) {
        body += chunk;
      }
      return JSON.parse(body);
    } catch (err) {
      if (err.code !== "ECONNRESET") {
        throw err;
      }
    }
  }
}

const clock = async (nr) => BigInt((await call(nr, "GET", "/clock")).us);
const body = (i) => ({ seq: i, text: "profile-".repeat(12) });

// Sends `n` adds with at most INFLIGHT requests in flight; resolves when `n` jobs completed.
async function runLoad(nr, n) {
  let next = 0;
  const senders = Array.from({ length: Math.min(INFLIGHT, n) }, async () => {
    while (next < n) {
      await call(nr, "POST", "/load", body(next++));
    }
  });
  await Promise.all([...senders, waitCount(nr, n)]);
  await call(nr, "POST", "/reset", {});
}

// QueueEvents reads from "$", so first wait until the store shows the read is live (neither
// backend announces it), then run one canary job through the whole path.
async function prove(adapter, store, nr) {
  const observer = await adapter.eventsObserver(store);
  try {
    const deadline = AbortSignal.timeout(30000);
    while (!(await observer.isLive(QUEUE))) {
      // allow-timer: no event says the blocking read reached the server; ask the server (live.js does the same)
      await delay(50, undefined, { signal: deadline });
    }
  } finally {
    await observer.close();
  }
  await runLoad(nr, 1);
}

// --- Analysis ---------------------------------------------------------------------------------

const toPath = (url) =>
  url?.startsWith("file:") ? fileURLToPath(url) : (url ?? "");
const isRepo = (url) => {
  const file = toPath(url);
  return (
    file === path.join(PACKAGE_DIR, "bull-queue.js") ||
    file.startsWith(path.join(PACKAGE_DIR, "lib") + path.sep)
  );
};
const site = (cf) =>
  `${path.relative(PACKAGE_DIR, toPath(cf.url))}:${cf.lineNumber + 1} ${cf.functionName || "(anonymous)"}`;
const top = (map, n = 5) => [...map].sort((a, b) => b[1] - a[1]).slice(0, n);

// Self time (ms) by repo frame inside [from, to] (hrtime microseconds).
function analyzeCpu(profile, from, to) {
  const byId = new Map(profile.nodes.map((n) => [n.id, n]));
  const frames = new Map();
  let external = 0;
  let time = profile.startTime;
  profile.samples.forEach((id, i) => {
    time += profile.timeDeltas[i];
    const end = time + (profile.timeDeltas[i + 1] ?? 0);
    const us = Math.min(end, to) - Math.max(time, from);
    const cf = byId.get(id).callFrame;
    if (us <= 0 || cf.functionName === "(idle)") return;
    if (isRepo(cf.url)) {
      frames.set(site(cf), (frames.get(site(cf)) ?? 0) + us / 1000);
    } else {
      external += us / 1000;
    }
  });
  return { frames: top(frames), external };
}

// Bytes by repo allocation site (the top stack frame), from the sampling heap profile.
function analyzeAllocations(profile) {
  const sites = new Map();
  let external = 0;
  const stack = [profile.head];
  while (stack.length) {
    const node = stack.pop();
    stack.push(...node.children);
    if (isRepo(node.callFrame.url)) {
      const key = site(node.callFrame);
      sites.set(key, (sites.get(key) ?? 0) + node.selfSize);
    } else {
      external += node.selfSize;
    }
  }
  return { sites: top(sites), external };
}

// --- One run ----------------------------------------------------------------------------------

async function connectInspector(nr) {
  const line = await nr.waitFor(
    "log",
    (l) => /Debugger listening on ws:/.test(l),
    {
      after: 0,
    },
  );
  const ws = new WebSocket(line.data.match(/ws:\/\/\S+/)[0]);
  const pending = new Map();
  let id = 0;
  ws.addEventListener("message", (ev) => {
    const msg = JSON.parse(ev.data);
    const waiter = pending.get(msg.id);
    pending.delete(msg.id);
    if (msg.error) waiter?.reject(new Error(JSON.stringify(msg.error)));
    else waiter?.resolve(msg.result);
  });
  const failAll = () => {
    for (const waiter of pending.values())
      waiter.reject(new Error("inspector closed"));
    pending.clear();
  };
  ws.addEventListener("close", failAll);
  ws.addEventListener("error", failAll);
  await once(ws, "open", { signal: AbortSignal.timeout(10000) });
  return {
    close: () => ws.close(),
    send(method, params = {}) {
      const waiter = Promise.withResolvers();
      pending.set(++id, waiter);
      ws.send(JSON.stringify({ id, method, params }));
      return waiter.promise;
    },
  };
}

// The value of a start that may be pending or failed (its starter reports a failure).
async function settled(pending) {
  try {
    return await pending;
  } catch {
    return undefined;
  }
}

async function runOne(backend, mode) {
  const adapter = ADAPTERS[backend];
  const dir = fs.mkdtempSync(path.join(OUT, `${backend}-${mode}-`));
  const names = [];
  let store;
  let nr;
  let startedStore;
  let startedNr;
  let cleaning;
  // Stops what has started so far, once; teardown and the signal handler await the same promise.
  const cleanup = () =>
    (cleaning ??= (async () => {
      try {
        await (await settled(startedNr))?.stop();
      } finally {
        await settled(startedStore);
        for (const name of names) {
          if (!(await removeContainer(name))) {
            failures.push(`container ${name} was not removed`);
          }
        }
      }
    })());
  active.add(cleanup);
  const result = { backend, mode };
  try {
    startedStore = adapter.start(undefined, { before: (n) => names.push(n) });
    store = await startedStore;
    if (cleaning) throw new Error("interrupted");
    startedNr = startNodeRed({
      settings: { logging: { console: { level: "info", metrics: false } } },
      nodeArgs:
        mode === "cpu"
          ? ["--cpu-prof", `--cpu-prof-dir=${dir}`, "--cpu-prof-interval=500"]
          : ["--inspect=127.0.0.1:0"],
    });
    nr = await startedNr;
    await nr.deploy(profileFlow(adapter, store));
    await nr.waitFor(
      "status",
      (s, rec) => rec.id === "run" && s.text === "connected",
    );
    await prove(adapter, store, nr);
    await runLoad(nr, WARMUP);
    if (mode === "cpu") {
      const start = await clock(nr);
      await runLoad(nr, LOAD);
      const end = await clock(nr);
      await nr.stop();
      nr = undefined;
      const files = fs
        .readdirSync(dir)
        .filter((f) => f.endsWith(".cpuprofile"));
      if (files.length !== 1) {
        throw new Error(
          `expected one .cpuprofile in ${dir}, found ${files.length}`,
        );
      }
      const profile = JSON.parse(
        fs.readFileSync(path.join(dir, files[0]), "utf8"),
      );
      result.cpu = analyzeCpu(profile, Number(start), Number(end));
    } else {
      const cdp = await connectInspector(nr);
      try {
        await cdp.send("HeapProfiler.startSampling", {
          samplingInterval: 8192,
          includeObjectsCollectedByMajorGC: true,
          includeObjectsCollectedByMinorGC: true,
        });
        await runLoad(nr, LOAD);
        const { profile } = await cdp.send("HeapProfiler.stopSampling");
        result.alloc = analyzeAllocations(profile);
      } finally {
        cdp.close();
      }
    }
  } finally {
    try {
      await cleanup();
    } finally {
      active.delete(cleanup);
    }
  }
  return result;
}

function render(r) {
  const per = (v) => (v / LOAD).toFixed(1);
  if (r.cpu) {
    return [
      `## ${r.backend} CPU: repo self time, ms (ms per 1000 jobs)`,
      ...r.cpu.frames.map(
        ([f, ms]) => `- ${f}: ${ms.toFixed(1)} (${per(ms * 1000)})`,
      ),
      `- external (dependencies, Node-RED, V8): ${r.cpu.external.toFixed(0)} ms`,
    ].join("\n");
  }
  return [
    `## ${r.backend} allocation: repo sites, bytes (bytes per job)`,
    ...r.alloc.sites.map(([f, b]) => `- ${f}: ${b} (${per(b)})`),
    `- external (dependencies, Node-RED, V8): ${(r.alloc.external / 1048576).toFixed(1)} MB`,
  ].join("\n");
}

async function main() {
  fs.mkdirSync(OUT, { recursive: true });
  const backends = (process.env.PROFILE_BACKENDS ?? "redis,postgres").split(
    ",",
  );
  const modes = (process.env.PROFILE_MODES ?? "cpu,memory").split(",");
  const sections = [];
  for (const backend of backends) {
    for (const mode of modes) {
      sections.push(render(await runOne(backend, mode)));
      console.log(sections.at(-1) + "\n");
    }
  }
  fs.writeFileSync(path.join(OUT, "profile.md"), sections.join("\n\n") + "\n");
  console.log(`report in ${path.join(OUT, "profile.md")}`);
  if (failures.length > 0) {
    throw new Error(failures.join("\n"));
  }
}

for (const signal of ["SIGINT", "SIGTERM"]) {
  process.on(signal, async () => {
    await Promise.allSettled([...active].map((cleanup) => cleanup()));
    process.exit(1);
  });
}

(async () => {
  try {
    await main();
  } catch (err) {
    console.error(err);
    process.exitCode = 1;
  }
})();
