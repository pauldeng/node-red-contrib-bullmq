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

// K3: a contract on repository files: the Claude instructions import AGENTS.md.
test("CLAUDE.md imports AGENTS.md", () => {
  assert.match(read("CLAUDE.md"), /^@AGENTS\.md$/m);
});

// K3: a contract on the shipped example flows: they parse, wire, point at localhost, and carry no credential.
test("every shipped example flow parses, wires, uses localhost and carries no credential", () => {
  const files = fs
    .readdirSync(path.join(repoRoot, "examples"))
    .filter((name) => name.endsWith(".json"));
  assert.ok(files.length > 0);
  for (const file of files) {
    const flow = JSON.parse(read(`examples/${file}`));
    const ids = new Set(flow.map((node) => node.id));
    for (const node of flow) {
      assert.ok(
        typeof node.id === "string" && node.id !== "",
        `${file}: every node has an id`,
      );
      assert.ok(
        !("credentials" in node),
        `${file}: ${node.id} has credentials`,
      );
    }
    assert.equal(ids.size, flow.length, `${file}: node ids are unique`);
    for (const node of flow) {
      for (const output of node.wires ?? []) {
        for (const target of output) {
          assert.ok(ids.has(target), `${file}: ${node.id} wires to ${target}`);
        }
      }
      if (
        ["bullmq cmd", "bullmq run", "bullmq events", "bullmq flow"].includes(
          node.type,
        )
      ) {
        assert.equal(
          flow.find((other) => other.id === node.queue)?.type,
          "bullmq-queue-server",
          `${file}: ${node.id} names a queue config node`,
        );
      }
    }
    const configs = flow.filter((node) => node.type === "bullmq-queue-server");
    assert.ok(configs.length > 0, `${file} has a config node`);
    for (const config of configs) {
      assert.ok(
        config.address === "localhost",
        `${file}: ${config.name} address is localhost`,
      );
      for (const field of ["clusterNodes", "sentinels"]) {
        assert.ok(!config[field], `${file}: ${config.name} has ${field}`);
      }
      assert.ok(
        !config.deployment || config.deployment === "single",
        `${file}: ${config.name} is a single-instance config`,
      );
      for (const field of [
        "password",
        "sentinelPassword",
        "tlsCa",
        "tlsCert",
        "tlsKey",
      ]) {
        assert.ok(!(field in config), `${file}: ${config.name} has ${field}`);
      }
    }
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
});

// K3: a contract on repository docs and example flows, not runtime logic.
test("the delayed job and scheduler lifecycle examples are documented and complete", () => {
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
  // The point of the example is that only the config node differs, so it must
  // really contain a working producer and worker.
  for (const type of ["bullmq cmd", "bullmq run"]) {
    assert.ok(
      example.some((node) => node.type === type),
      `missing ${type}`,
    );
  }
});

// K3: a contract on repository docs and example flows, not runtime logic.
test("examples include scheduled and cron notification flows", () => {
  const fileText = read("examples/scheduled_notifications.json");
  const example = JSON.parse(fileText);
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
});
