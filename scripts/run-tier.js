#!/usr/bin/env node
"use strict";

// Test tier runner: `node scripts/run-tier.js ci|full`. See docs/TESTING.md.
// Runs every stage with one fresh NODE_V8_COVERAGE directory, then checks that each stage
// contributed runtime coverage, that every case in test/required-cases.json passed (a skip is
// a failure; browser cases come from the Playwright JSON report), reports coverage with c8 (no threshold), and checks editor coverage.
// Testing hook: TIER_NO_COVERAGE=<stage,...> runs those stages without coverage, to prove the
// contributor check fails.
const { spawn } = require("node:child_process");
const { once } = require("node:events");
const fs = require("node:fs/promises");
const { existsSync } = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { childEnv } = require("../test/helpers/node-red");

const ROOT = path.resolve(__dirname, "..");
const BIN = path.join(ROOT, "node_modules", ".bin");
const NODE = process.execPath;
const tier = process.argv[2];
if (tier !== "ci" && tier !== "full") {
  console.error("usage: node scripts/run-tier.js ci|full");
  process.exit(2);
}
const full = tier === "full";
const OPT_IN_OFF = {
  BULLMQ_INTEGRATION: "",
  BULLMQ_INTEGRATION_FULL: "",
  BULLMQ_INTEGRATION_POSTGRES: "",
  BULLMQ_EXTERNAL_BACKEND: "",
};

// `filtered`: the environment of a Node-RED child (no deployment credential, no debug variable),
// for a stage that never needs them and whose spawn a NODE_DEBUG log would print.
async function run(command, args, env = {}, filtered = false) {
  const child = spawn(command, args, {
    cwd: ROOT,
    env: { ...(filtered ? childEnv() : process.env), ...env },
    stdio: "inherit",
  });
  try {
    // "error" (spawn failure) rejects; a stage killed by a signal has no exit code: report it.
    const [code, signal] = await once(child, "close");
    return code ?? `signal ${signal}`;
  } catch (err) {
    console.error(err.message);
    return 1;
  }
}

async function main() {
  const work = await fs.mkdtemp(path.join(os.tmpdir(), `bullmq-${tier}-`));
  try {
    await runTier(work);
  } finally {
    await fs.rm(work, { recursive: true, force: true });
  }
}

async function readJson(file, problems) {
  try {
    return JSON.parse(await fs.readFile(file, "utf8"));
  } catch (err) {
    problems.push(`cannot read ${path.basename(file)}: ${err.message}`);
    return {};
  }
}

// node:test TAP escapes "\\" and "#" in test names.
function tapName(raw) {
  return raw.replace(/\\([\\#])/g, "$1");
}

async function runTier(work) {
  const covDir = path.join(work, "v8");
  await fs.mkdir(covDir);
  const tapFiles = [];
  const deploymentResults = path.join(work, "deployments.json");
  const playwrightResults = path.join(work, "playwright.json");
  const browserRunDir = path.join(work, "browser-run");
  const editorRaw = path.join(ROOT, "coverage", "editor-raw");
  const noCoverage = (process.env.TIER_NO_COVERAGE || "").split(",");

  // A node --test stage that writes a TAP file next to the spec output on stdout.
  const nodeTest = (name, env, files) => {
    const tap = path.join(work, `${name}.tap`);
    tapFiles.push(tap);
    return {
      name,
      env,
      args: [
        NODE,
        "--test",
        "--test-concurrency=1",
        "--test-reporter=spec",
        "--test-reporter-destination=stdout",
        "--test-reporter=tap",
        `--test-reporter-destination=${tap}`,
        ...files,
      ],
    };
  };
  const stages = [
    // Opt-in variables from the calling shell must not change what a stage runs.
    { name: "unit", args: ["npm", "test"], env: { ...OPT_IN_OFF } },
    // The harness tracer runs first, on its own: a broken harness fails here, in a few
    // seconds, before the longer suite starts.
    nodeTest("harness", { ...OPT_IN_OFF, BULLMQ_INTEGRATION: "1" }, [
      "test/integration-harness.test.js",
    ]),
    nodeTest(
      "integration",
      {
        ...OPT_IN_OFF,
        BULLMQ_INTEGRATION: "1",
        BULLMQ_INTEGRATION_FULL: full ? "1" : "",
      },
      ["test/integration-standalone.test.js"],
    ),
    ...(full
      ? [
          nodeTest(
            "postgres",
            { ...OPT_IN_OFF, BULLMQ_INTEGRATION_POSTGRES: "1" },
            [
              "test/integration-postgres.test.js",
              "test/integration-postgres-tls.test.js",
            ],
          ),
          {
            name: "deployments",
            args: ["npm", "run", "test:deployments"],
            env: {
              ...OPT_IN_OFF,
              BULLMQ_DEPLOYMENT_RESULTS: deploymentResults,
            },
          },
        ]
      : []),
    {
      name: "playwright",
      before: () => fs.rm(editorRaw, { recursive: true, force: true }),
      filtered: true,
      env: {
        PLAYWRIGHT_JSON_OUTPUT_NAME: playwrightResults,
        PLAYWRIGHT_RUN_DIR: browserRunDir,
      },
      // Playwright discards the webServer's exit code. The supervisor removes this directory
      // only after both containers are gone, so a directory left behind fails the tier.
      after: async () => {
        if (existsSync(browserRunDir)) {
          problems.push(
            "the browser run left its directory behind: a container was not removed (see its name above)",
          );
          await fs.rm(browserRunDir, { recursive: true, force: true });
        }
      },
      args: [
        path.join(BIN, "playwright"),
        "test",
        "--reporter=list,json",
        ...(full ? [] : ["--grep", "@smoke"]),
      ],
    },
    // Reads the Playwright output, not V8 runtime coverage.
    {
      name: "editor-coverage",
      args: [NODE, "scripts/check-editor-coverage.js"],
      noRuntimeCoverage: true,
    },
    // Local tier only: lists the UIs that still need a visual inspection. Never fails.
    ...(full
      ? [
          {
            name: "ui-inspect",
            args: [NODE, "scripts/ui-inspect.js"],
            noRuntimeCoverage: true,
            filtered: true,
          },
        ]
      : []),
  ];

  const summary = [];
  const problems = [];
  const seen = new Set();
  for (const stage of stages) {
    await stage.before?.();
    console.log(`\n==> ${tier}: stage ${stage.name}`);
    const covered =
      !stage.noRuntimeCoverage && !noCoverage.includes(stage.name);
    const started = Date.now();
    const code = await run(
      stage.args[0],
      stage.args.slice(1),
      {
        ...stage.env,
        NODE_V8_COVERAGE: covered ? covDir : "",
      },
      stage.filtered,
    );
    await stage.after?.();
    const seconds = (Date.now() - started) / 1000;
    let note = code === 0 ? "pass" : `FAIL (${code})`;
    if (code !== 0) {
      problems.push(`stage ${stage.name} exited ${code}`);
    }
    if (!stage.noRuntimeCoverage) {
      // The contributor check: a stage must have written a new file that mentions bull-queue.js.
      let contributed = false;
      for (const file of await fs.readdir(covDir)) {
        if (seen.has(file)) {
          continue;
        }
        seen.add(file);
        contributed ||= (
          await fs.readFile(path.join(covDir, file), "utf8")
        ).includes("bull-queue.js");
      }
      if (!contributed) {
        problems.push(
          `stage ${stage.name} wrote no runtime coverage for bull-queue.js`,
        );
        note += ", no coverage";
      }
    }
    summary.push(
      `${stage.name.padEnd(16)} ${note.padEnd(24)} ${seconds.toFixed(1)}s`,
    );
  }

  // The manifest: every required case must have passed, in the TAP output or the deployment results.
  const manifest = await readJson(
    path.join(ROOT, "test", "required-cases.json"),
    problems,
  );
  // Two sources, never mixed: a harness test must not stand in for a required browser case.
  const status = new Map(); // node:test (TAP)
  const browserStatus = new Map(); // Playwright
  for (const tap of tapFiles) {
    let text = "";
    try {
      text = (await fs.readFile(tap, "utf8")).replace(/\r/g, "");
    } catch {
      // a stage that wrote no TAP file contributes no cases
    }
    // Indented lines are subtests. The manifest names leaf tests, so they count too.
    for (const m of text.matchAll(
      /^\s*(not )?ok \d+ - (.*?)(?: # (SKIP|TODO)\b.*)?$/gm,
    )) {
      status.set(tapName(m[2]), m[1] ? "fail" : m[3] ? "skipped" : "pass");
    }
  }
  // Browser cases: the JSON reporter's title of each spec (tags are not part of it).
  const browser = await readJson(playwrightResults, problems);
  // A pass needs every run "expected" AND expected to pass: test.fail() (annotation, or an
  // expectedStatus of "failed") turns a failing test into an "expected" one. A title that
  // appears twice is ambiguous and never passes.
  const walk = (suite) => {
    for (const spec of suite.specs ?? []) {
      const passed = spec.tests.every(
        (t) =>
          t.status === "expected" &&
          t.expectedStatus === "passed" &&
          !(t.annotations ?? []).some((a) => a.type === "fail"),
      );
      const skipped = spec.tests.some((t) => t.status === "skipped");
      browserStatus.set(
        spec.title,
        browserStatus.has(spec.title)
          ? "ambiguous"
          : passed
            ? "pass"
            : skipped
              ? "skipped"
              : "fail",
      );
    }
    (suite.suites ?? []).forEach(walk);
  };
  walk(browser);
  const required = [
    ...(manifest.ci ?? []),
    ...(full ? (manifest.full ?? []) : []),
  ];
  // Browser cases are the "<backend> UI: ..." names; they come from Playwright only.
  const resultOf = (name) =>
    (/^(redis|postgres) UI: /.test(name) ? browserStatus : status).get(name);
  const missing = required.filter((name) => resultOf(name) !== "pass");
  const deployed = full ? await readJson(deploymentResults, problems) : {};
  const missingDeployments = full
    ? (manifest.deployments ?? []).filter((name) => deployed[name] !== "pass")
    : [];
  for (const name of missing) {
    problems.push(`required case ${resultOf(name) ?? "missing"}: ${name}`);
  }
  for (const name of missingDeployments) {
    problems.push(`required deployment did not pass: ${name}`);
  }
  const total =
    required.length + (full ? (manifest.deployments ?? []).length : 0);
  const manifestLine = `${total - missing.length - missingDeployments.length}/${total} required cases passed`;

  console.log("\n==> runtime coverage (bull-queue.js and lib/, no threshold)");
  const report = await run(path.join(BIN, "c8"), [
    "report",
    "--all",
    `--temp-directory=${covDir}`,
    "--include=bull-queue.js",
    "--include=lib/**",
    "--reporter=text",
  ]);
  if (report !== 0) {
    problems.push(`c8 report exited ${report}`);
  }

  console.log(`\n==> ${tier} tier summary`);
  console.log(summary.join("\n"));
  console.log(`manifest         ${manifestLine}`);
  for (const problem of problems.slice(0, 8)) {
    console.log(`  problem: ${problem}`);
  }
  if (problems.length > 8) {
    console.log(`  ... and ${problems.length - 8} more problems`);
  }
  console.log(
    problems.length === 0 ? `${tier} tier PASSED` : `${tier} tier FAILED`,
  );
  process.exitCode = problems.length === 0 ? 0 : 1;
}

(async () => {
  try {
    await main();
  } catch (err) {
    console.error(err.stack || err);
    process.exitCode = 1;
  }
})();
