const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");

const html = fs.readFileSync(
  path.join(__dirname, "..", "bull-queue.html"),
  "utf8",
);

function helpBlock(type) {
  const pattern = new RegExp(
    `<script type="text/html" data-help-name="${type}">([\\s\\S]*?)<\\/script>`,
  );
  const match = html.match(pattern);
  assert.ok(match, `missing help block for ${type}`);
  return match[1];
}

// The editor behavior is asserted in a real browser, in test/playwright/editor.spec.js: the six
// node types and their defaults, the tabs and rows per backend, the keep-count and pool-max
// validation, the worker validation, the legacy backend default, the telemetry rows and the job
// actions. Only the help text, which is a repository file, is checked here.

// K3: the help text is a repository file; a contract that every field and link stays documented.
test("help documents every config node field", () => {
  const help = helpBlock("bullmq-queue-server");
  for (const text of [
    "Queue",
    "Backend",
    "Deployment",
    "Host",
    "Port",
    "Database Name",
    "Schema",
    "Pool Max",
    "Migrations",
    "Cluster Nodes",
    "Sentinels",
    "Master",
    "Database",
    "Username",
    "Password",
    "Sentinel User",
    "Sentinel Pass",
    "TLS",
    "Sentinel TLS",
    "Verify TLS",
    "TLS Server Name",
    "CA",
    "Client Cert",
    "Client Key",
    "Prefix",
    "Keep Completed",
    "Keep Failed",
    "defaultJobOptions",
    "Telemetry",
    "Service Name",
    "Metrics",
  ]) {
    assert.ok(help.includes(text), `must include ${text}`);
  }
});

// K3: the help text is a repository file; every node type keeps a help block.
test("every node type has a help block", () => {
  for (const type of [
    "bullmq-queue-server",
    "bullmq cmd",
    "bullmq run",
    "bullmq job",
    "bullmq events",
    "bullmq flow",
  ]) {
    helpBlock(type);
  }
});

// K3: the help text is a repository file; a contract that every field and link stays documented.
test("help links BullMQ API references to official API docs", () => {
  const expectedLinks = [
    "https://docs.bullmq.io/api/classes/v6.Queue.html",
    "https://docs.bullmq.io/api/interfaces/v6.QueueOptions.html",
    "https://docs.bullmq.io/api/classes/v6.Queue.html#add",
    "https://docs.bullmq.io/api/types/v6.JobsOptions.html",
    "https://docs.bullmq.io/api/types/v6.DeduplicationOptions.html",
    "https://docs.bullmq.io/api/classes/v6.Queue.html#setglobalratelimit",
    "https://docs.bullmq.io/api/classes/v6.Queue.html#upsertjobscheduler",
    "https://docs.bullmq.io/api/classes/v6.Worker.html",
    "https://docs.bullmq.io/api/interfaces/v6.WorkerOptions.html",
    "https://docs.bullmq.io/api/classes/v6.Job.html",
    "https://docs.bullmq.io/api/classes/v6.UnrecoverableError.html",
    "https://docs.bullmq.io/api/classes/v6.QueueEvents.html",
    "https://docs.bullmq.io/api/classes/v6.FlowProducer.html",
    "https://docs.bullmq.io/api/types/v6.FlowJob.html",
  ];

  for (const link of expectedLinks) {
    assert.ok(html.includes(link), `editor help must link ${link}`);
  }
});

// K3: the help text is a repository file; a contract that every field and link stays documented.
test("help explains the hard options with a guide link and an example", () => {
  const expected = {
    "bullmq-queue-server": [
      "https://docs.bullmq.io/bull/patterns/redis-cluster",
      "https://docs.bullmq.io/guide/queues/auto-removal-of-jobs",
      "https://docs.bullmq.io/guide/telemetry",
      "https://docs.bullmq.io/guide/postgresql#migrations",
    ],
    "bullmq cmd": [
      "https://www.nodecron.com/cron-tester.html",
      "https://github.com/harrisiirak/cron-parser",
      "https://docs.bullmq.io/guide/job-schedulers/repeat-strategies",
      "https://docs.bullmq.io/guide/retrying-failing-jobs",
      "https://docs.bullmq.io/guide/jobs/prioritized",
      "https://docs.bullmq.io/guide/queues/auto-removal-of-jobs",
      "https://docs.bullmq.io/guide/queues/removing-jobs",
      "https://docs.bullmq.io/guide/workers/concurrency",
      "https://docs.bullmq.io/guide/queues/global-concurrency",
      "https://docs.bullmq.io/guide/rate-limiting",
    ],
    "bullmq run": ["https://docs.bullmq.io/guide/workers/stalled-jobs"],
    "bullmq flow": [
      "https://docs.bullmq.io/guide/flows/fail-parent",
      "https://docs.bullmq.io/guide/flows/ignore-dependency",
      "https://docs.bullmq.io/guide/flows/remove-dependency",
    ],
  };
  for (const [type, texts] of Object.entries(expected)) {
    const help = helpBlock(type);
    for (const text of texts) {
      assert.ok(help.includes(text), `${type} help must include ${text}`);
    }
  }
  const migrations = "https://docs.bullmq.io/guide/postgresql#migrations";
  assert.equal(html.split(migrations).length - 1, 1);
});

// K3: the job help tells the flow to delete msg.cmd before it returns to the node, and does
// not offer moveToWaitingChildren (unsupported, docs/RULES.md).
test("the job help clears msg.cmd and does not offer moveToWaitingChildren", () => {
  const help = helpBlock("bullmq job");
  assert.match(help, /delete msg\.cmd;/);
  assert.doesNotMatch(help, /moveToWaitingChildren/);
});
