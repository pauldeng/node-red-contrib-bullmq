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

test("editor defines templates and registrations for all node types", () => {
  for (const type of [
    "bullmq-queue-server",
    "bullmq run",
    "bullmq cmd",
    "bullmq job",
    "bullmq events",
    "bullmq flow",
  ]) {
    assert.match(html, new RegExp(`data-template-name="${type}"`));
    assert.match(html, new RegExp(`registerType\\("${type}"`));
  }
});

// Which field sits on which tab, the row toggles per backend and deployment,
// and the per-backend port memory are checked live in editor.spec.js ("each
// config setting sits on its tab", "PostgreSQL backend toggles its rows").

test("auto-removal fields accept only blank or non-negative whole numbers", () => {
  for (const field of ["removeOnComplete", "removeOnFail"]) {
    assert.match(
      html,
      new RegExp(
        `<input[^>]+type="number"[^>]+id="node-config-input-${field}"[^>]+min="0"[^>]+step="1"`,
      ),
    );
    assert.match(
      html,
      new RegExp(`${field}: \\{[^}]+validate: validateKeepCount`),
    );
  }
});

test("the PostgreSQL pool max accepts blank but not zero", () => {
  assert.match(
    html,
    /<input[^>]+type="number"[^>]+id="node-config-input-max"[^>]+min="1"[^>]+step="1"/,
  );
  // Blank, undefined and null all mean "use the default"; anything else has
  // to be a whole number of at least one.
  assert.match(
    html,
    /if \(value === "" \|\| value === undefined \|\| value === null\)/,
  );
  assert.match(html, /Number\(value\) >= 1/);
  // Only PostgreSQL is held to it. Node-RED validates hidden fields too, and a
  // Redis config flagged invalid by the hidden pool row cannot be corrected.
  assert.match(
    html,
    /return this\.backend !== "postgres" \|\| validatePoolMax\(value\);/,
  );
});

test("config editor seeds backend for flows saved without it", () => {
  // Editor defaults never migrate saved JSON, so a flow saved before the
  // backend selector existed must still open as Redis with migrations on.
  assert.match(html, /backend: \{ value: "redis"/);
  assert.match(html, /migrate: \{ value: true \}/);
  assert.match(
    html,
    /if \(!this\.backend\) \{\s*\$\("#node-config-input-backend"\)\.val\("redis"\);/,
  );
  // The migrate box itself is checked live: editor.spec.js opens a config saved
  // without it and saves it back on.
});

test("worker, job, events, and flow editors expose their stable config fields", () => {
  for (const field of [
    "completionMode",
    "ackTimeout",
    "concurrency",
    "maxStartedAttempts",
    "limiterMax",
    "limiterDuration",
    "action",
    "events",
  ]) {
    assert.match(html, new RegExp(`node-input-${field}`));
  }
});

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
    "npm install pg",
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

test("shared connection help is backend-neutral and documents PostgreSQL SNI", () => {
  const help = helpBlock("bullmq-queue-server");
  assert.match(help, /validating private backend certificates/);
  assert.match(help, /node-postgres[\s\S]*literal IP address/);
  assert.match(help, /grows backend storage without bound/);
  assert.doesNotMatch(help, /validating private Redis certificates/);
});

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

test("editor does not expose the unsuitable waiting-children transition", () => {
  assert.doesNotMatch(html, /moveToWaitingChildren/);
});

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

test("worker fields use positive integer and paired limiter validation", () => {
  assert.match(html, /function positiveInteger\(value\)/);
  assert.match(html, /function optionalPositivePair\(value, otherProperty\)/);
  assert.match(html, /concurrency:\s*\{[^}]*validate: positiveInteger/);
  assert.match(html, /limiterMax:\s*\{[^}]*validate:/);
  assert.match(html, /limiterDuration:\s*\{[^}]*validate:/);
});

test("editor hides irrelevant rows and teaches configured completion", () => {
  assert.match(html, /id="node-config-input-name" placeholder="email-jobs"/);
  // The rows toggling with the deployment and the completion mode is checked
  // live in editor.spec.js ("toggles deployment and completion-specific rows").
  assert.match(helpBlock("bullmq job"), /delete msg\.cmd;/);
});

test("telemetry fields default off and have their own rows", () => {
  assert.match(html, /telemetry:\s*\{\s*value:\s*false\s*\}/);
  assert.match(html, /telemetryServiceName:\s*\{\s*value:\s*""\s*\}/);
  assert.match(html, /telemetryMetrics:\s*\{\s*value:\s*false\s*\}/);
  // The rows toggling with the box is checked live in editor.spec.js.
});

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
