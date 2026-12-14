"use strict";

// The Playwright webServer: a real Redis and a real PostgreSQL container, then Node-RED with the
// package, in one ordered lifecycle. The cleanup is armed first and runs in reverse: Node-RED
// stops (and exits normally, so V8 writes coverage), then both containers, then the run
// directory. Paths and the PostgreSQL password come from playwright.config.js.
const { spawn } = require("node:child_process");
const { randomBytes } = require("node:crypto");
const { once } = require("node:events");
const fs = require("node:fs/promises");
const path = require("node:path");

const { childEnv } = require("../helpers/node-red");
const {
  REDIS_ADAPTER,
  removeContainer,
  startPostgres,
} = require("../helpers/stores");

const ROOT = path.join(__dirname, "..", "..");
const RUN_DIR = process.env.PLAYWRIGHT_RUN_DIR;
const NODE_RED_GRACE_MS = 20000;

let starts = [];
const names = []; // every container this run started or began to start
let removalFailed = false;
let child;
let cleaning;
let stopping = false; // set first by cleanup: startup spawns nothing after it
let ownedDir = false; // only a directory this process created is removed

// Idempotent: every signal and every failure path ends here.
function cleanup() {
  stopping = true;
  cleaning ??= (async () => {
    if (child && child.exitCode === null && child.signalCode === null) {
      child.kill("SIGTERM");
      try {
        await once(child, "exit", {
          signal: AbortSignal.timeout(NODE_RED_GRACE_MS),
        });
      } catch {
        child.kill("SIGKILL");
        await once(child, "exit");
      }
    }
    // A store that is still starting is waited for. Every recorded container is removed (one
    // that never came up is "no such container", which counts as removed); a container that
    // stays is reported by name and fails the run, and the run directory is kept.
    await Promise.allSettled(starts);
    const removed = await Promise.all(names.map(removeContainer));
    removalFailed = removed.includes(false);
    if (ownedDir && !removalFailed) {
      await fs.rm(RUN_DIR, { recursive: true, force: true });
    }
  })();
  return cleaning;
}

async function exitAfterCleanup(code) {
  try {
    await cleanup();
  } finally {
    process.exit(removalFailed ? 1 : code);
  }
}

async function main() {
  for (const signal of ["SIGTERM", "SIGINT"]) {
    process.on(signal, () => exitAfterCleanup(0));
  }
  process.on("uncaughtException", (err) => {
    console.error(err.message);
    exitAfterCleanup(1);
  });

  await fs.mkdir(RUN_DIR, { mode: 0o700 });
  ownedDir = true;
  // The container's only credential: a file Docker reads (--env-file), so it is in no argument
  // and no environment. It is always inside the directory created above ("wx": a new file, mode
  // 0600) and goes with it; the workers read it from the same place.
  const passwordFile = path.join(RUN_DIR, "postgres.env");
  await fs.writeFile(
    passwordFile,
    `POSTGRES_PASSWORD=${randomBytes(18).toString("hex")}\n`,
    { mode: 0o600, flag: "wx" },
  );
  // Recorded before `docker run`, and refused once cleanup has begun.
  const lifecycle = {
    before(name) {
      if (stopping) {
        throw new Error("stopping: no container is started");
      }
      names.push(name);
    },
  };
  starts = [
    REDIS_ADAPTER.start(undefined, lifecycle),
    startPostgres(passwordFile, lifecycle),
  ];
  const [redis, postgres] = await Promise.all(starts);
  // No credentials: the workers get the password from their environment.
  await fs.writeFile(
    path.join(RUN_DIR, "ports.json"),
    JSON.stringify({
      redis: { port: redis.port },
      postgres: {
        port: postgres.port,
        user: postgres.user,
        database: postgres.database,
      },
    }),
    { mode: 0o600 },
  );

  if (stopping) return;
  const userDir = path.join(RUN_DIR, "user");
  await fs.mkdir(userDir);
  await fs.writeFile(path.join(userDir, "flows.json"), "[]\n");
  const settingsFile = path.join(RUN_DIR, "settings.js");
  await fs.writeFile(
    settingsFile,
    `module.exports = ${JSON.stringify({
      uiPort: 18889,
      uiHost: "127.0.0.1",
      userDir,
      flowFile: "flows.json",
      credentialSecret: randomBytes(24).toString("hex"),
      httpAdminMiddleware: "TOKEN_MIDDLEWARE",
      nodesDir: [ROOT],
      editorTheme: { tours: false, projects: { enabled: false } },
      telemetry: { enabled: false },
      logging: { console: { level: "error" } },
    }).replace(
      '"TOKEN_MIDDLEWARE"',
      `(req, res, next) => { res.set("X-Run-Token", ${JSON.stringify(process.env.PLAYWRIGHT_RUN_TOKEN)}); next(); }`,
    )};\n`,
    { mode: 0o600 },
  );
  // Synchronous with the check: cleanup cannot begin between them.
  if (stopping) return;
  child = spawn(
    process.execPath,
    [require.resolve("node-red/red.js"), "-u", userDir, "-s", settingsFile],
    { stdio: "inherit", cwd: ROOT, env: childEnv() },
  );
  child.on("exit", (code) => {
    // Node-RED ended on its own (or after cleanup stopped it): take the stores down with it.
    exitAfterCleanup(code ?? 1);
  });
}

(async () => {
  try {
    await main();
  } catch (err) {
    console.error(err.message);
    await exitAfterCleanup(1);
  }
})();
