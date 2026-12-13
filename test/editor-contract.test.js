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
  // pg ships with the package: the help must not tell users to install it.
  assert.ok(help.includes("driver is installed with this package"));
  assert.doesNotMatch(help, /needs <code>pg<\/code> installed|npm install pg/);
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
    "bullmq-otel",
    "npm install bullmq-otel",
    "exportPrometheusMetrics",
    "Example",
  ]) {
    assert.ok(help.includes(text), `must include ${text}`);
  }
});

// K3: the help text is a repository file; a contract that every field and link stays documented.
test("shared connection help is backend-neutral and documents PostgreSQL SNI", () => {
  const help = helpBlock("bullmq-queue-server");
  assert.match(help, /validating private backend certificates/);
  assert.match(help, /node-postgres[\s\S]*literal IP address/);
  assert.match(help, /grows backend storage without bound/);
  assert.doesNotMatch(help, /validating private Redis certificates/);
});

// K3: the help text is a repository file; a contract that every field and link stays documented.
test("help documents runtime node fields and message examples", () => {
  const expected = {
    "bullmq cmd": [
      "Name",
      "Queue",
      "msg.cmd",
      "msg.payload",
      "msg.jobName",
      "msg.jobData",
      "msg.jobopts",
      "delay",
      "priority",
      "deduplication",
      "setGlobalRateLimit",
      "Example",
    ],
    "bullmq run": [
      "Name",
      "Queue",
      "Completion",
      "Ack Timeout",
      "Concurrency",
      "Max Started Attempts",
      "Limiter Max",
      "Limiter Duration",
      "msg.payload",
      "msg.job",
      "msg.bull",
      "Example",
    ],
    "bullmq job": [
      "Name",
      "Action",
      "complete",
      "fail",
      "failUnrecoverable",
      "progress",
      "rateLimit",
      "removeDeduplicationKey",
      "getChildrenValues",
      "getFailedChildrenValues",
      "removeUnprocessedChildren",
      "moveToWait",
      "moveToDelayed",
      "updateData",
      "msg.cmd",
      "Example",
    ],
    "bullmq events": [
      "Name",
      "Queue",
      "Events",
      "completed",
      "failed",
      "delayed",
      "deduplicated",
      "progress",
      "msg.topic",
      "msg.payload",
      "msg.bull",
      "Example",
    ],
    "bullmq flow": [
      "Name",
      "Queue",
      "msg.payload",
      "msg.flowopts",
      "parent",
      "children",
      "queueName",
      "Example",
    ],
  };

  for (const [type, texts] of Object.entries(expected)) {
    const help = helpBlock(type);
    for (const text of texts) {
      // A literal substring check, not a pattern match: building a regex here
      // meant escaping every metacharacter back out again, and a hand-escaped
      // hostname like docs.bullmq.io is exactly the shape CodeQL flags as an
      // incomplete hostname regexp.
      assert.ok(
        help.includes(text),
        `${type} help must mention ${JSON.stringify(text)}`,
      );
    }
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
      // The existing Migrations link: present once, not duplicated.
      "https://docs.bullmq.io/guide/postgresql#migrations",
    ],
    "bullmq cmd": [
      "https://www.nodecron.com/cron-tester.html",
      "https://github.com/harrisiirak/cron-parser",
      "https://docs.bullmq.io/guide/job-schedulers/repeat-strategies",
      "*/10 * * * * *",
      "0 30 9 * * 1-5",
      "Quartz",
      "https://docs.bullmq.io/guide/retrying-failing-jobs",
      'type: "exponential"',
      "https://docs.bullmq.io/guide/jobs/prioritized",
      "changePriority",
      "https://docs.bullmq.io/guide/queues/auto-removal-of-jobs",
      "https://docs.bullmq.io/guide/queues/removing-jobs",
      'msg.cmd = "clean"',
      "msg.grace",
      "https://docs.bullmq.io/guide/workers/concurrency",
      "https://docs.bullmq.io/guide/queues/global-concurrency",
      "https://docs.bullmq.io/guide/rate-limiting",
    ],
    "bullmq run": ["https://docs.bullmq.io/guide/workers/stalled-jobs"],
    "bullmq flow": [
      "https://docs.bullmq.io/guide/flows/fail-parent",
      "https://docs.bullmq.io/guide/flows/ignore-dependency",
      "https://docs.bullmq.io/guide/flows/remove-dependency",
      "failParentOnFailure",
      "ignoreDependencyOnFailure",
      "removeDependencyOnFailure",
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

// K3: the help text is a repository file; a contract on what the job help teaches.
test("the job help tells the flow to delete msg.cmd before it returns to the node", () => {
  assert.match(helpBlock("bullmq job"), /delete msg\.cmd;/);
});

// K3: the help text is a repository file. The job node does not support moveToWaitingChildren
// (docs/RULES.md), so its help must not offer it.
test("the job help does not offer moveToWaitingChildren", () => {
  assert.doesNotMatch(helpBlock("bullmq job"), /moveToWaitingChildren/);
});
