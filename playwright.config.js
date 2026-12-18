"use strict";

const crypto = require("node:crypto");
const os = require("node:os");
const fs = require("node:fs");
const path = require("node:path");
const { defineConfig } = require("@playwright/test");

// Once per run, inherited by the webServer and every worker: paths and a token, nothing is
// created here and no credential is in the environment. start-node-red.js creates the run
// directory (mode 0700), generates the PostgreSQL password into <run dir>/postgres.env (mode 0600;
// a password in the environment would show in NODE_DEBUG=child_process output), writes the
// stores' ports (no credentials) to the port file, and removes the directory.
// A deployment credential in the caller's shell is never needed here: drop it before the
// webServer and the workers inherit it (the browser suite deploys only its own settings).
for (const name of Object.keys(process.env)) {
  if (
    !["PLAYWRIGHT_RUN_DIR", "PLAYWRIGHT_RUN_TOKEN"].includes(name) &&
    /^MEMORYDB_|PASSWORD|SECRET|TOKEN|KEY|CREDENTIAL|AUTH/i.test(name)
  ) {
    delete process.env[name];
  }
}
// No spawn diagnostic at all: Playwright's own webServer spawn would print its environment.
delete process.env.NODE_DEBUG;
// Review screenshots never land in the working tree (git add -A would pick them up).
if (process.env.UI_SCREENSHOT_DIR) {
  // Created first, so a symlink anywhere on the path is resolved before the check.
  fs.mkdirSync(path.resolve(process.env.UI_SCREENSHOT_DIR), {
    recursive: true,
  });
  const shots = fs.realpathSync(path.resolve(process.env.UI_SCREENSHOT_DIR));
  const rel = path.relative(fs.realpathSync(__dirname), shots);
  if (
    rel === "" ||
    !(rel === ".." || rel.startsWith(`..${path.sep}`) || path.isAbsolute(rel))
  ) {
    throw new Error(
      `UI_SCREENSHOT_DIR ${shots} is inside the repository; use a directory outside it`,
    );
  }
  process.env.UI_SCREENSHOT_DIR = shots;
}
process.env.PLAYWRIGHT_RUN_DIR ??= path.join(
  os.tmpdir(),
  `bullmq-pw-${crypto.randomBytes(6).toString("hex")}`,
);
// Node-RED answers every admin request with this header, and the tests reset flows only on an
// instance that sends it: another Node-RED on the port must never be wiped.
process.env.PLAYWRIGHT_RUN_TOKEN ??= crypto.randomBytes(12).toString("hex");

// Container pull, PostgreSQL init and Node-RED start.
const SETUP_MS = 180000;

module.exports = defineConfig({
  testDir: "test/playwright",
  // Drag and drop, a deploy, a first PostgreSQL migration and the store check: the slowest case
  // takes 9 s, so this is a margin of six.
  timeout: 60000,
  workers: 1,
  use: {
    baseURL: "http://127.0.0.1:18889",
    // Room for the canvas and the debug sidebar side by side.
    viewport: { width: 1600, height: 1000 },
    // A trace, video or screenshot would record what the dialog shows.
    // CI keeps a trace and a screenshot of a failed test for the uploaded artifact.
    trace: process.env.CI ? "retain-on-failure" : "off",
    video: "off",
    screenshot: process.env.CI ? "only-on-failure" : "off",
  },
  webServer: {
    command: "node test/playwright/start-node-red.js",
    url: "http://127.0.0.1:18889",
    reuseExistingServer: false,
    // SIGTERM first so Node-RED exits normally and V8 writes coverage. The script then stops
    // Node-RED (up to 20 s) and removes both containers in parallel (each remove is tried twice,
    // 10 s each): 20 + 2 * 10 s, plus a start still in flight, well inside this.
    gracefulShutdown: { signal: "SIGTERM", timeout: 90000 },
    timeout: SETUP_MS,
  },
});
