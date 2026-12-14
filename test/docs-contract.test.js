const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");

const repoRoot = path.join(__dirname, "..");

function read(relativePath) {
  return fs.readFileSync(path.join(repoRoot, relativePath), "utf8");
}

// K3: a contract on repository docs and example flows, not runtime logic.
test("agent and user documentation files exist", () => {
  for (const file of [
    "CLAUDE.md",
    "AGENTS.md",
    "CHANGELOG.md",
    "CONTRIBUTING.md",
    "SECURITY.md",
    "docs/REFERENCE_MAP.md",
    "docs/RULES.md",
    "docs/ARCHITECTURE.md",
    "docs/NODE_GUIDE.md",
    "docs/CHANGE_WORKFLOW.md",
    "docs/TESTING.md",
    "docs/TROUBLESHOOTING.md",
    "docs/MIGRATION.md",
    "docs/COMMANDS.md",
    "docs/CONNECTIONS.md",
    "docs/TELEMETRY.md",
    "docs/RELEASE.md",
  ]) {
    assert.ok(fs.existsSync(path.join(repoRoot, file)), `${file} missing`);
  }
});

// K3: a contract on repository docs and example flows, not runtime logic.
test("agent instructions keep global rules and the Claude import discoverable", () => {
  assert.match(read("AGENTS.md"), /^## Before Any Change$/m);
  assert.match(read("CLAUDE.md"), /^@AGENTS\.md$/m);
});

// K3: a contract on repository docs and example flows, not runtime logic.
test("README documents BullMQ migration, supported deployments, and unsupported features", () => {
  const readme = read("README.md");
  for (const text of [
    "BullMQ 6.7.14",
    "Node-RED 5",
    "Node.js 24",
    "@pauldeng/node-red-contrib-bullmq",
    "npm install @pauldeng/node-red-contrib-bullmq",
    "https://github.com/pauldeng/node-red-contrib-bullmq",
    "Redis Cluster",
    "AWS MemoryDB",
    "Sentinel",
    "Unsupported",
    "maxmemory-policy=noeviction",
    "Append Only File",
    "clear text",
    "Bull v4 Redis data is not automatically migrated",
  ]) {
    assert.ok(readme.includes(text), `must include ${text}`);
  }
});

// K3: a contract on repository docs and example flows, not runtime logic.
test("production docs cover persistence, payload protection, and flow retention", () => {
  const connections = read("docs/CONNECTIONS.md");
  const nodeGuide = read("docs/NODE_GUIDE.md");
  for (const text of [
    "Append Only File",
    "maxmemory-policy=noeviction",
    "clear text",
    "sentinelRetryStrategy",
  ]) {
    assert.match(connections, new RegExp(text));
  }
  for (const text of ["bullmq flow", "queuesOptions", "job's own `opts`"]) {
    assert.match(nodeGuide, new RegExp(text));
  }
  assert.match(connections, /same Redis hash tag/);
  assert.match(nodeGuide, /independent root trees/);
  assert.doesNotMatch(nodeGuide, /only way to add jobs to several queues/);
});

// K3: a contract on repository docs and example flows, not runtime logic.
test("release documentation covers npm and Node-RED Flow Library publication", () => {
  const release = read("docs/RELEASE.md");
  for (const text of [
    "npm pack --dry-run",
    "npm publish",
    "trusted publishing",
    "flows.nodered.org",
    "Node-RED Flow Library",
    "npm run test:deployments",
    "MEMORYDB_ENABLED=1",
  ]) {
    assert.ok(release.includes(text), `must include ${text}`);
  }
});

// K3: a contract on repository docs and example flows, not runtime logic.
test("examples include the required basecasts scheduled job flow", () => {
  const example = read("examples/example_flow.json");
  assert.match(example, /"name"\s*:\s*"basecasts"/);
  assert.match(example, /gateway-FCC23DFFFE0AA2A8/);
  assert.match(example, /30 9,19,29,39,49,59 \* \* \* \*/);
  assert.match(example, /"type"\s*:\s*"bullmq events"/);
  assert.match(example, /"type"\s*:\s*"bullmq flow"/);
});

// K3: a contract on repository docs and example flows, not runtime logic.
test("examples include simple BullMQ feature import flows", () => {
  const fileText = read("examples/bullmq_features.json");
  const example = JSON.parse(fileText);
  const readme = read("examples/README.md");
  const nodeText = JSON.stringify(example);
  const functionText = example
    .filter((node) => node.type === "function")
    .map((node) => node.func)
    .join("\n");
  const searchableText = `${nodeText}\n${functionText}`;

  for (const label of [
    "delay: send later",
    "delay: series of one-off jobs",
    "delay: series at exact date-times",
    "priority: high priority",
    "dedupe: same job once",
    "rate limit: 2 per second",
    "scheduler: every minute",
    "manual ack worker",
    "flow: parent plus child",
  ]) {
    assert.ok(nodeText.includes(label), `must include ${label}`);
    assert.match(readme, new RegExp(label.split(":")[0], "i"));
  }

  for (const text of [
    "delay: 10000",
    "priority: 1",
    "deduplication: { id: msg.payload }",
    'msg.cmd = "setGlobalRateLimit"',
    'msg.cmd = "upsertJobScheduler"',
    'msg.repeat = { pattern: "*/1 * * * *" }',
    'msg.cmd = "addBulk"',
    "Date.parse(at) - now",
    '"bullmq events"',
    '"bullmq job"',
    '"bullmq flow"',
  ]) {
    assert.ok(searchableText.includes(text), `must include ${text}`);
  }
});

// K3: a contract on repository docs and example flows, not runtime logic.
test("examples include a dedicated BullMQ v6 Job Scheduler flow", () => {
  const fileText = read("examples/repeatable_jobs.json");
  const example = JSON.parse(fileText);
  const readme = read("examples/README.md");
  const nodeText = JSON.stringify(example);
  const functionText = example
    .filter((node) => node.type === "function")
    .map((node) => node.func)
    .join("\n");
  const searchableText = `${nodeText}\n${functionText}`;

  for (const label of [
    "scheduler: upsert basecasts job",
    "scheduler: getJobSchedulers",
    "scheduler: getJobSchedulersCount",
    "scheduler: getJobScheduler",
    "scheduler: removeJobScheduler",
    "scheduler: stopAndRemoveAllJobs",
    "scheduler: upsert with timezone",
  ]) {
    assert.ok(searchableText.includes(label), `must include ${label}`);
  }

  for (const text of [
    'msg.cmd = "upsertJobScheduler"',
    'pattern: "30 9,19,29,39,49,59 * * * *"',
    'tz: "UTC"',
    'msg.cmd = "stopAndRemoveAllJobs"',
    'msg.cmd = "getJobSchedulers"',
    'msg.cmd = "getJobSchedulersCount"',
    'msg.cmd = "removeJobScheduler"',
    "msg.schedulerId = msg.payload",
    'msg.cmd = "getJobScheduler"',
    "gateway-FCC23DFFFE0AA2A8",
  ]) {
    assert.ok(searchableText.includes(text), `must include ${text}`);
  }

  assert.match(readme, /repeatable_jobs\.json/);
  assert.match(readme, /stopAndRemoveAllJobs/);
});

const flatten = (text) => text.replace(/\s+/g, " ");

// K3: a contract on repository docs and example flows, not runtime logic.
test("every supported msg.repeat field has one example in the help, the command docs and an example flow", () => {
  const fields = {
    pattern: '{ pattern: "0 9 * * *" }',
    every: "{ every: 5000 }",
    tz: '{ pattern: "0 9 * * *", tz: "Asia/Tokyo" }',
    startDate: '{ every: 60000, startDate: "2030-01-01T00:00:00Z" }',
    endDate: '{ every: 60000, endDate: "2030-12-31T00:00:00Z" }',
    limit: "{ every: 5000, limit: 10 }",
    immediately: '{ pattern: "0 0 1 1 *", immediately: true }',
    offset: "{ every: 10000, offset: 3000 }",
  };
  const html = read("bull-queue.html");
  const help = html.match(
    /<script type="text\/html" data-help-name="bullmq cmd">([\s\S]*?)<\/script>/,
  )[1];
  const commands = read("docs/COMMANDS.md");
  const example = JSON.parse(read("examples/repeatable_jobs.json"));
  const exampleCode = example
    .filter((node) => node.type === "function")
    .map((node) => node.func)
    .join("\n");
  for (const [field, repeat] of Object.entries(fields)) {
    assert.ok(help.includes(`<code>${field}</code>`), `help names ${field}`);
    // The help may break an example over several lines to fit a narrow sidebar.
    assert.ok(flatten(help).includes(repeat), `help shows ${field}`);
    assert.ok(
      commands.includes(`| \`${field}\``),
      `COMMANDS.md names ${field}`,
    );
    assert.ok(commands.includes(`\`${repeat}\``), `COMMANDS.md shows ${field}`);
    assert.ok(
      exampleCode.includes(
        `msg.repeat = ${field === "endDate" ? "{ every: 60000, endDate: Date.now() + 30 * 24 * 3600 * 1000 }" : repeat};`,
      ),
      `the example flow shows ${field}`,
    );
  }
  assert.match(
    help,
    /Bull v4 fields <code>cron<\/code> and <code>utc<\/code> are rejected/,
  );
});

// K3: a contract on repository docs and example flows, not runtime logic.
test("the deduplication options and the debounce example are documented", () => {
  const help = read("bull-queue.html").match(
    /<script type="text\/html" data-help-name="bullmq cmd">([\s\S]*?)<\/script>/,
  )[1];
  const commands = read("docs/COMMANDS.md");
  const guide = read("docs/NODE_GUIDE.md");
  const options = ["ttl", "extend", "replace", "reschedule"];
  for (const option of options) {
    assert.ok(help.includes(`<code>${option}</code>`), `help names ${option}`);
    assert.ok(
      commands.includes(`| \`${option}\``),
      `COMMANDS.md names ${option}`,
    );
    assert.ok(guide.includes(`\`${option}\``), `NODE_GUIDE.md names ${option}`);
  }
  assert.match(
    help,
    /<code>reschedule<\/code>:[^<]*(?:<code>[^<]*<\/code>[^<]*)*works only while the existing job is delayed[\s\S]*?<code>replace: true<\/code> overrides <code>reschedule<\/code>/,
  );
  for (const [name, text] of [
    ["COMMANDS.md", commands],
    ["NODE_GUIDE.md", guide],
  ]) {
    assert.match(
      text,
      /`reschedule` acts only while the existing job is delayed/,
      name,
    );
    assert.match(text, /`replace: true` overrides (it|`reschedule`)/, name);
  }
  assert.ok(
    flatten(help).includes(
      'deduplication: { id: "customer-42-report", reschedule: true }',
    ),
  );
  assert.ok(
    commands.includes(
      'deduplication: { id: "customer-42-report", reschedule: true }',
    ),
  );
  const example = JSON.parse(read("examples/delayed_jobs.json"));
  const code = example
    .filter((node) => node.type === "function")
    .map((node) => node.func)
    .join("\n");
  assert.ok(code.includes("reschedule: true"), "the example debounces");
  assert.match(
    read("examples/README.md"),
    /deduplication: \{ id, reschedule: true \}/,
  );
});

// K3: a contract on repository docs and example flows, not runtime logic.
test("the delayed job and scheduler lifecycle examples are documented and complete", () => {
  const readme = read("examples/README.md");
  const cases = {
    "examples/delayed_jobs.json": {
      queues: ["delaycasts", "delaysteps"],
      code: [
        "delay: 600000",
        '"getJobState"',
        '"getDelayed"',
        '"getDelayedCount"',
        "msg.timestamp",
        '"changeDelay"',
        '"promoteJob"',
        '"promoteJobs"',
        "updateData",
        "reschedule: true",
      ],
      types: ["bullmq cmd", "bullmq run", "bullmq job", "debug", "inject"],
    },
    "examples/job_scheduler_lifecycle.json": {
      queues: ["schedulercasts"],
      code: [
        "every: 2000",
        "version 1",
        "version 2",
        "limit: 2",
        '"getJobScheduler"',
        '"removeJobScheduler"',
      ],
      types: ["bullmq cmd", "bullmq run", "debug", "inject"],
    },
  };
  for (const [file, expected] of Object.entries(cases)) {
    const example = JSON.parse(read(file));
    const name = path.basename(file);
    assert.match(
      readme,
      new RegExp(`## \`${name.replace(".", "\\.")}\``),
      name,
    );
    const code = example.map((node) => node.func || "").join("\n");
    for (const text of expected.code) {
      assert.ok(
        `${code}${JSON.stringify(example)}`.includes(text),
        `${name} must include ${text}`,
      );
    }
    for (const type of expected.types) {
      assert.ok(
        example.some((node) => node.type === type),
        `${name} must have ${type}`,
      );
    }
    const queues = example.filter(
      (node) => node.type === "bullmq-queue-server",
    );
    assert.deepEqual(
      queues.map((queue) => queue.name),
      expected.queues,
    );
    for (const queue of queues) {
      assert.equal(queue.address, "localhost");
      assert.ok(!("password" in queue));
      assert.ok(
        readme.includes(`\`${queue.name}\``),
        `README names ${queue.name}`,
      );
    }
  }
});

// K3: a contract on repository docs and example flows, not runtime logic.
test("testing docs describe the executable Docker deployment matrix", () => {
  const testing = read("docs/TESTING.md");
  for (const text of [
    "npm run test:deployments",
    "single-noauth",
    "single-auth",
    "single-tls",
    "cluster-auth",
    "cluster-tls",
    "sentinel-auth",
    "sentinel-tls",
    "MEMORYDB_ENABLED=1",
  ]) {
    assert.ok(testing.includes(text), `must include ${text}`);
  }
});

// K3: a contract on repository docs and example flows, not runtime logic.
test("repository text does not contain MemoryDB secret assignments", () => {
  const forbiddenPatterns = [
    /MEMORYDB_PASSWORD\s*=\s*["'][^"']+["']/,
    /MEMORYDB_USERNAME\s*=\s*["'][^"']+["']/,
    /clustercfg\.memdb\.bchgcd\.memorydb\.ap-southeast-2\.amazonaws\.com/,
  ];
  const files = [
    "README.md",
    "CLAUDE.md",
    "AGENTS.md",
    "docs/REFERENCE_MAP.md",
    "docs/RULES.md",
    "docs/ARCHITECTURE.md",
    "docs/NODE_GUIDE.md",
    "docs/CHANGE_WORKFLOW.md",
    "docs/TESTING.md",
    "docs/TROUBLESHOOTING.md",
    "docs/MIGRATION.md",
    "docs/COMMANDS.md",
    "docs/CONNECTIONS.md",
    "docs/TELEMETRY.md",
    "examples/README.md",
    "examples/example_flow.json",
    "examples/bullmq_features.json",
    "examples/repeatable_jobs.json",
    "examples/scheduled_notifications.json",
    "examples/delayed_jobs.json",
    "examples/job_scheduler_lifecycle.json",
    "examples/postgres_backend.json",
    "package.json",
  ];

  const allText = files
    .filter((file) => fs.existsSync(path.join(repoRoot, file)))
    .map(read)
    .join("\n");
  for (const pattern of forbiddenPatterns) {
    assert.doesNotMatch(allText, pattern);
  }
});

// K3: a contract on repository docs and example flows, not runtime logic.
test("examples include a PostgreSQL backend flow", () => {
  const example = JSON.parse(read("examples/postgres_backend.json"));
  const readme = read("examples/README.md");
  const queue = example.find((node) => node.type === "bullmq-queue-server");

  assert.equal(queue.backend, "postgres");
  assert.equal(queue.database, "bullmq");
  assert.equal(queue.migrate, true);
  // Redis-only fields stay empty, so flipping the selector back needs no
  // cleanup and the flow does not imply a topology PostgreSQL has no concept
  // of.
  for (const field of ["clusterNodes", "sentinels", "prefix", "db"]) {
    assert.equal(queue[field], "", `${field} must be empty on a postgres flow`);
  }
  // A shipped flow carries no credential of any kind.
  assert.equal(queue.address, "localhost");
  for (const field of ["password", "tlsCa", "tlsCert", "tlsKey"]) {
    assert.ok(!(field in queue), `a shipped flow must not carry ${field}`);
  }

  // The point of the example is that only the config node differs, so it must
  // really contain a working producer and worker.
  for (const type of ["bullmq cmd", "bullmq run"]) {
    assert.ok(
      example.some((node) => node.type === type),
      `missing ${type}`,
    );
  }
  assert.match(readme, /postgres_backend\.json/);
  assert.doesNotMatch(readme, /npm install pg/);
});

// K3: a contract on repository docs and example flows, not runtime logic.
test("examples include scheduled and cron notification flows", () => {
  const fileText = read("examples/scheduled_notifications.json");
  const example = JSON.parse(fileText);
  const readme = read("examples/README.md");
  const functionText = example
    .filter((node) => node.type === "function")
    .map((node) => node.func)
    .join("\n");
  const searchableText = `${JSON.stringify(example)}\n${functionText}`;

  for (const label of [
    "notify: schedule user series",
    "notify: cron daily digest",
    "notify: remove cron digest",
    "notification worker",
    "deliver notification",
  ]) {
    assert.ok(searchableText.includes(label), `must include ${label}`);
  }

  for (const text of [
    'msg.cmd = "addBulk"',
    'msg.cmd = "upsertJobScheduler"',
    'msg.cmd = "removeJobScheduler"',
    // The ISO-8601 instant is converted to a delay at enqueue time, which is
    // the whole point of the scheduled series.
    "new Date(job.time).getTime()",
    "delay: Math.max(0, scheduledAt - now)",
    // A custom job id cannot contain ":", so neither the separator nor the
    // instant may be the raw ISO string.
    "${user.userId}-${job.message.type}-${scheduledAt}",
    'pattern: "0 0 8 * * *"',
    'tz: "UTC"',
    "msg.payload.message",
  ]) {
    assert.ok(searchableText.includes(text), `must include ${text}`);
  }

  // A shipped example that the README does not mention is one nobody finds.
  assert.match(readme, /scheduled_notifications\.json/);
  assert.match(readme, /eligible/);

  // Never a real endpoint or secret in a shipped flow.
  const queue = example.find((node) => node.type === "bullmq-queue-server");
  assert.equal(queue.address, "localhost");
  assert.equal(queue.username, "");
  assert.ok(!("password" in queue), "a shipped flow must carry no password");
});

// K3: a contract on repository docs and example flows, not runtime logic.
test("public package docs and helpers use the BullMQ repo name and Node.js 24 support", () => {
  const files = [
    "README.md",
    "docs/REFERENCE_MAP.md",
    "docs/RULES.md",
    "docs/ARCHITECTURE.md",
    "docs/NODE_GUIDE.md",
    "docs/CHANGE_WORKFLOW.md",
    "docs/TESTING.md",
    "docs/TROUBLESHOOTING.md",
    "docs/MIGRATION.md",
    "docs/COMMANDS.md",
    "docs/CONNECTIONS.md",
    "docs/TELEMETRY.md",
    "examples/README.md",
    "CONTRIBUTING.md",
    "package.json",
    "package-lock.json",
    "scripts/run-deployment-tests.js",
    "test/playwright/start-node-red.js",
  ];

  const allText = files
    .filter((file) => fs.existsSync(path.join(repoRoot, file)))
    .map(read)
    .join("\n");

  assert.doesNotMatch(
    allText,
    /github\.com\/pauldeng\/node-red-contrib-bull(?!mq)/,
    "old repository URL must not remain in public docs or helpers",
  );
  // The retired floor is checked only in the current-floor docs and helpers.
  // package-lock.json is excluded: its dependencies declare their own ">=22.9.0".
  // docs/MIGRATION.md is excluded: it must name the old floor.
  const currentFloorText = files
    .filter(
      (file) => !["package-lock.json", "docs/MIGRATION.md"].includes(file),
    )
    .filter((file) => fs.existsSync(path.join(repoRoot, file)))
    .map(read)
    .join("\n");
  assert.doesNotMatch(
    currentFloorText,
    /Node\.js 22\b|>=22\b/,
    "Node.js 22.9 must not remain the public runtime floor",
  );
  assert.doesNotMatch(
    allText,
    /Node\.js 18|Node\.js 20|Node-RED 4\.1|>=4\.1\.0/,
    "the retired Node.js 18 / Node-RED 4.1 floors must not creep back",
  );
  assert.match(allText, /github\.com\/pauldeng\/node-red-contrib-bullmq/);
  // Each file that states the floor must state the current one.
  for (const file of ["README.md", "CONTRIBUTING.md", "docs/RULES.md"]) {
    assert.match(read(file), /Node\.js 24\b/, `${file} must state Node.js 24`);
  }
});

// K3: a contract on repository docs and example flows, not runtime logic.
test("maintained docs match current BullMQ runtime contracts", () => {
  const readme = read("README.md");
  const changelog = read("CHANGELOG.md");
  const referenceMap = read("docs/REFERENCE_MAP.md");
  const architecture = read("docs/ARCHITECTURE.md");
  const nodeGuide = read("docs/NODE_GUIDE.md");
  const testing = read("docs/TESTING.md");
  const troubleshooting = read("docs/TROUBLESHOOTING.md");
  const commands = read("docs/COMMANDS.md");
  const connections = read("docs/CONNECTIONS.md");
  const release = read("docs/RELEASE.md");

  for (const example of [
    "examples/example_flow.json",
    "examples/bullmq_features.json",
    "examples/repeatable_jobs.json",
  ]) {
    assert.match(readme, new RegExp(example.replaceAll(".", "\\.")));
  }
  assert.doesNotMatch(readme, /required `basecasts`/);
  assert.doesNotMatch(testing, /required `basecasts`/);

  assert.match(referenceMap, /test\/shutdown\.test\.js/);
  assert.match(referenceMap, /test\/async-style\.test\.js/);
  assert.match(testing, /shutdown\.test\.js/);
  assert.match(testing, /async-style\.test\.js/);

  assert.match(architecture, /`bullmq cmd`.*shared queue's backend/i);
  assert.match(architecture, /config node owns the shared queue/i);
  assert.doesNotMatch(commands, /msg\.command/);
  assert.doesNotMatch(nodeGuide, /msg\.command/);

  for (const event of [
    "active",
    "added",
    "cleaned",
    "completed",
    "deduplicated",
    "delayed",
    "drained",
    "duplicated",
    "failed",
    "paused",
    "progress",
    "removed",
    "resumed",
    "stalled",
    "waiting",
    "waiting-children",
  ]) {
    assert.match(nodeGuide, new RegExp(`\\b${event}\\b`));
  }

  for (const text of [
    "bare IPv6",
    "bracketed IPv6",
    "redis://",
    "rediss://",
    "sentinelTls",
    "URL credentials",
  ]) {
    assert.ok(
      connections.toLowerCase().includes(text.toLowerCase()),
      `must include ${text}`,
    );
  }
  assert.match(connections, /schemes?.*agree with.*TLS/i);
  assert.match(connections, /DNS lookup passthrough/i);
  assert.doesNotMatch(connections, /TLS-enabled cluster discovery/);
  assert.match(connections, /rejects unauthorized certificates by default/i);
  assert.doesNotMatch(connections, /`memorydb`.*compatibility alias/i);
  assert.match(connections, /read only from Node-RED credentials/i);

  assert.doesNotMatch(troubleshooting, /msg\.jobopts\.jobId/);
  assert.doesNotMatch(release, /\.github\/workflows\/codeql\.yml/);
  assert.match(release, /Code scanning.*default setup/i);

  for (const text of [
    "BullMQ 6.7.14",
    "ioredis 5.11.1",
    "resource",
    "URL credentials",
    "limiter",
  ]) {
    assert.match(changelog, new RegExp(text, "i"));
  }
});

// K3: a contract on repository docs: every shipped function has one row in docs/COMPLEXITY.md.
test("docs/COMPLEXITY.md has one row for each shipped function", () => {
  const { execFileSync } = require("node:child_process");
  const output = execFileSync(
    process.execPath,
    ["scripts/complexity-inventory.js", "--check"],
    { cwd: repoRoot, encoding: "utf8" },
  );
  assert.match(output, /^\d+ rows match/);
});

test("the complexity check rejects a row with an empty time, space, result or calls cell", () => {
  const { spawnSync } = require("node:child_process");
  const os = require("node:os");
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "complexity-"));
  try {
    const copy = path.join(dir, "COMPLEXITY.md");
    // Blank the time, aux space, result space and calls cells of the first row.
    const lines = read("docs/COMPLEXITY.md").split("\n");
    const at = lines.findIndex((line) => /^\| `[^`]+`\s*\|/.test(line));
    const cells = lines[at].split("|");
    for (let i = 2; i <= 5; i += 1) cells[i] = "  ";
    lines[at] = cells.join("|");
    fs.writeFileSync(copy, lines.join("\n"));
    const result = spawnSync(
      process.execPath,
      ["scripts/complexity-inventory.js", "--check", copy],
      { cwd: repoRoot, encoding: "utf8" },
    );
    assert.equal(result.status, 1);
    assert.match(result.stderr, /empty time, space, result or calls cell: \S+/);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("the complexity check ignores fenced rows and finds spaced duplicates", () => {
  const { spawnSync } = require("node:child_process");
  const os = require("node:os");
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "complexity-"));
  const check = (lines) => {
    const copy = path.join(dir, "COMPLEXITY.md");
    fs.writeFileSync(copy, lines.join("\n"));
    return spawnSync(
      process.execPath,
      ["scripts/complexity-inventory.js", "--check", copy],
      { cwd: repoRoot, encoding: "utf8" },
    );
  };
  try {
    const lines = read("docs/COMPLEXITY.md").split("\n");
    const at = lines.findIndex((line) => /^\| `[^`]+`\s*\|/.test(line));
    const key = /^\| `([^`]+)`/.exec(lines[at])[1];
    // A required row inside a fenced block does not count: the row is missing.
    const fenced = [...lines];
    fenced.splice(at, 1, "```", lines[at], "```");
    const missing = check(fenced);
    assert.equal(missing.status, 1);
    assert.ok(missing.stderr.includes(`missing from table: ${key}`));
    // A duplicate with a leading space and spaces in the key cell still counts.
    const spaced = [...lines, lines[at].replace("| `", " |  ` ")];
    const duplicate = check(spaced);
    assert.equal(duplicate.status, 1);
    assert.ok(duplicate.stderr.includes(`duplicated in table: ${key}`));
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
