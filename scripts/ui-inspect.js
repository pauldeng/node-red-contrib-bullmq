#!/usr/bin/env node
"use strict";

// Which editor UIs still need a human/LLM visual inspection (local tier only, never CI).
//   node scripts/ui-inspect.js                    list the UIs whose hash changed or is missing
//   node scripts/ui-inspect.js --run              take the screenshots for those UIs only
//                                                 (into $UI_SCREENSHOT_DIR, default os tmpdir)
//   node scripts/ui-inspect.js --record <name>    record the current hashes of those UIs
// A dialog UI is hashed from its node's template, script and help in bull-queue.html; a UI test
// from its source (plus the helpers above the tests). Records: .ui-inspected.json (git-ignored),
// { ui: { hash, date, reviewer } }. Listing never fails a tier; a failed --run exits 1.
const { createHash } = require("node:crypto");
const { spawnSync } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");

const { childEnv } = require("../test/helpers/node-red");

const ROOT = path.resolve(__dirname, "..");
const RECORDS = path.join(ROOT, ".ui-inspected.json");
const NODES = [
  "bullmq-queue-server",
  "bullmq cmd",
  "bullmq run",
  "bullmq job",
  "bullmq events",
  "bullmq flow",
];
// An upgrade of the editor or of the browser driver changes what every UI looks like.
const versions = ["node-red", "@playwright/test"]
  .map(
    (pkg) =>
      require(path.join(ROOT, "node_modules", pkg, "package.json")).version,
  )
  .join(" ");
const hash = (text) =>
  createHash("sha256")
    .update(versions + text)
    .digest("hex")
    .slice(0, 16);

function currentUis() {
  const uis = {};
  const html = fs.readFileSync(path.join(ROOT, "bull-queue.html"), "utf8");
  const scripts = [
    ...html.matchAll(/<script type="([^"]+)"([^>]*)>([\s\S]*?)<\/script>/g),
  ];
  const shotsSpec = fs.readFileSync(
    path.join(ROOT, "test/playwright/ui-shots.spec.js"),
    "utf8",
  );
  for (const type of NODES) {
    const parts = scripts.filter(
      ([, kind, attrs, body]) =>
        attrs.includes(`"${type}"`) ||
        (kind === "text/javascript" && body.includes(`registerType("${type}"`)),
    );
    uis[`dialog: ${type}`] = {
      // The dialog markup and the screenshot spec that renders it.
      hash: hash(parts.map((p) => p[0]).join("\n") + shotsSpec),
      grep: "editor UIs",
    };
  }
  const spec = fs.readFileSync(
    path.join(ROOT, "test/playwright/ui.spec.js"),
    "utf8",
  );
  const [helpers, ...cases] = spec.split(/^ {2,4}scenario\(\n/m);
  // Everything before the first case: imports, helpers and the scenario() wrapper.
  const shared = helpers;
  for (const source of cases) {
    const name = source.match(/"([^"]+)"/)[1];
    const escaped = name.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    uis[`test: ${name}`] = {
      hash: hash(shared + source),
      grep: `UI: ${escaped}`,
    };
  }
  return uis;
}

function pending(uis) {
  const records = fs.existsSync(RECORDS)
    ? JSON.parse(fs.readFileSync(RECORDS, "utf8"))
    : {};
  return Object.entries(uis).filter(
    ([ui, { hash: h }]) => records[ui]?.hash !== h,
  );
}

function main() {
  const [mode, reviewer] = process.argv.slice(2);
  const uis = currentUis();
  const todo = pending(uis);
  console.log(
    todo.length === 0
      ? "ui-inspect: every UI has been inspected at its current hash"
      : `ui-inspect: ${todo.length} of ${Object.keys(uis).length} UIs need inspection:\n${todo.map(([ui]) => `  ${ui}`).join("\n")}`,
  );
  if (mode === "--run" && todo.length > 0) {
    // A fresh directory per run under the caller's base: no stale image can survive a failed
    // run, and nothing the caller already keeps there is deleted.
    const requested = path.resolve(
      process.env.UI_SCREENSHOT_DIR || path.join(os.tmpdir(), "ui-inspect"),
    );
    // Created first, so a symlink anywhere on the path is resolved before the check.
    fs.mkdirSync(requested, { recursive: true });
    const base = fs.realpathSync(requested);
    const rel = path.relative(fs.realpathSync(ROOT), base);
    if (
      rel === "" ||
      !(rel === ".." || rel.startsWith(`..${path.sep}`) || path.isAbsolute(rel))
    ) {
      console.error(
        `ui-inspect: ${base} is inside the repository; use a directory outside it`,
      );
      process.exit(2);
    }
    fs.mkdirSync(base, { recursive: true });
    const dir = fs.mkdtempSync(path.join(base, "shots-"));
    const grep = [...new Set(todo.map(([, { grep: g }]) => g))].join("|");
    console.log(`ui-inspect: screenshots into ${dir}`);
    // Playwright reports a failed container removal only by leaving its run directory behind
    // (it discards the webServer's exit code), as run-tier.js checks.
    const runDir =
      fs.mkdtempSync(path.join(os.tmpdir(), "ui-inspect-")) + "/run";
    const { status } = spawnSync(
      path.join(ROOT, "node_modules/.bin/playwright"),
      ["test", "--grep", grep],
      {
        cwd: ROOT,
        stdio: "inherit",
        // A Node-RED child's environment: no deployment credential in a spawn log.
        env: {
          ...childEnv(),
          PLAYWRIGHT_RUN_DIR: runDir,
          UI_SCREENSHOT_DIR: dir,
        },
      },
    );
    const left = fs.existsSync(runDir);
    fs.rmSync(path.dirname(runDir), { recursive: true, force: true });
    if (status !== 0 || left) {
      throw new Error(
        left
          ? "the browser run left its directory behind: a container was not removed"
          : `the screenshot run failed (exit ${status})`,
      );
    }
  }
  if (mode === "--record" && reviewer) {
    const records = fs.existsSync(RECORDS)
      ? JSON.parse(fs.readFileSync(RECORDS, "utf8"))
      : {};
    const date = new Date().toISOString().slice(0, 10);
    for (const [ui, { hash: h }] of todo) {
      records[ui] = { hash: h, date, reviewer };
    }
    fs.writeFileSync(RECORDS, JSON.stringify(records, null, 2) + "\n");
    console.log(`ui-inspect: recorded ${todo.length} UIs for ${reviewer}`);
  }
}

try {
  main();
} catch (err) {
  console.log(`ui-inspect: ${err.message}`);
  // Listing never fails a tier; a failed --run does.
  process.exitCode = process.argv[2] === "--run" ? 1 : 0;
}
