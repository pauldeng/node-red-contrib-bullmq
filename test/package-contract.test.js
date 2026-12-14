const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");

const packageJson = require("../package.json");
const packageLock = require("../package-lock.json");
const repoRoot = path.join(__dirname, "..");

function read(relativePath) {
  return fs.readFileSync(path.join(repoRoot, relativePath), "utf8");
}

// K3: a contract on package.json, the lockfile and the workflows, not runtime logic.
test("package metadata targets BullMQ, Node.js 24+, and Node-RED 5.x", () => {
  assert.equal(packageJson.name, "@pauldeng/node-red-contrib-bullmq");
  assert.equal(packageJson.version, "3.0.0");
  assert.equal(packageJson.main, "bull-queue.js");
  assert.equal(
    packageJson.description,
    "BullMQ job queue nodes for Node-RED, backed by Redis or PostgreSQL",
  );
  assert.equal(packageJson.repository?.type, "git");
  assert.equal(
    packageJson.repository?.url,
    "git+https://github.com/pauldeng/node-red-contrib-bullmq.git",
  );
  assert.equal(
    packageJson.homepage,
    "https://github.com/pauldeng/node-red-contrib-bullmq#readme",
  );
  assert.equal(
    packageJson.bugs?.url,
    "https://github.com/pauldeng/node-red-contrib-bullmq/issues",
  );
  assert.equal(
    packageJson.publishConfig?.registry,
    "https://registry.npmjs.org/",
  );
  assert.equal(packageJson.publishConfig?.access, "public");

  assert.equal(packageJson.dependencies?.bull, undefined);
  assert.equal(packageJson.dependencies?.["sprintf-js"], undefined);
  assert.equal(packageJson.dependencies?.bullmq, "6.7.14");
  assert.equal(packageJson.dependencies?.ioredis, "6.1.1");
  assert.equal(
    packageLock.packages?.["node_modules/bullmq"]?.version,
    "6.7.14",
  );
  // BullMQ 6 dropped ioredis to an optional peer dependency, so nothing in
  // bullmq's own tree pins it any more. Our direct dependency is the only
  // reason a Redis client resolves at all: assert the resolved version, and
  // assert the peer contract we are satisfying.
  assert.equal(
    packageLock.packages?.["node_modules/bullmq"]?.dependencies?.ioredis,
    undefined,
  );
  assert.equal(
    packageLock.packages?.["node_modules/bullmq"]?.peerDependencies?.ioredis,
    ">=5.0.0",
  );
  assert.equal(
    packageLock.packages?.["node_modules/bullmq"]?.peerDependenciesMeta?.ioredis
      ?.optional,
    true,
  );
  assert.equal(
    packageLock.packages?.["node_modules/ioredis"]?.version,
    "6.1.1",
  );
  assert.equal(
    packageLock.packages?.["node_modules/ioredis"]?.version,
    "6.1.1",
  );
  assert.equal(
    packageLock.packages?.["node_modules/bullmq/node_modules/ioredis"],
    undefined,
  );

  assert.equal(packageJson.engines?.node, ">=24");
  assert.equal(packageJson["node-red"]?.version, ">=5.0.0 <6");

  assert.equal(packageJson.devDependencies?.["@playwright/test"], "1.66.0");

  // bullmq-otel is the only optional peer: optional so a Redis-only install
  // does not pull it, and pinned as a devDependency so tests exercise it.
  assert.equal(typeof packageJson.peerDependencies?.["bullmq-otel"], "string");
  assert.equal(
    packageJson.peerDependenciesMeta?.["bullmq-otel"]?.optional,
    true,
  );
  assert.equal(packageJson.dependencies?.["bullmq-otel"], undefined);
  // pg ships with the package, exact-pinned like bullmq and ioredis.
  assert.equal(packageJson.dependencies?.pg, "8.23.1");
  assert.equal(packageJson.peerDependencies?.pg, undefined);
  assert.equal(packageJson.peerDependenciesMeta?.pg, undefined);
  assert.equal(packageJson.devDependencies?.pg, undefined);
  assert.equal(packageLock.packages?.["node_modules/pg"]?.version, "8.23.1");
  assert.equal(packageLock.packages?.["node_modules/pg"]?.dev, undefined);
  assert.equal(packageJson.devDependencies?.["node-red"], "5.0.10");
  assert.equal(packageJson.devDependencies?.prettier, "3.10.2");
  // test/helpers/otel-recorder.js imports it directly in the Node-RED child.
  assert.equal(packageJson.devDependencies?.["@opentelemetry/api"], "1.10.0");
  // Runtime tests drive a real Node-RED child process; the in-process helper is gone.
  assert.equal(
    packageJson.devDependencies?.["node-red-node-test-helper"],
    undefined,
  );

  // Tests run on node:test; mocha and sinon are not used directly.
  assert.equal(packageJson.devDependencies?.mocha, undefined);
  assert.equal(packageJson.devDependencies?.sinon, undefined);
});

// K3: a contract on package.json, the lockfile and the workflows, not runtime logic.
test("package lock root metadata mirrors publish package metadata", () => {
  const rootPackage = packageLock.packages?.[""];

  assert.equal(packageLock.name, packageJson.name);
  assert.equal(packageLock.version, packageJson.version);
  assert.equal(rootPackage?.name, packageJson.name);
  assert.equal(rootPackage?.version, packageJson.version);
  assert.equal(rootPackage?.engines?.node, packageJson.engines.node);
});

// K3: a contract on package.json, the lockfile and the workflows, not runtime logic.
test("runtime code no longer imports bull or sprintf-js", () => {
  const runtime = fs.readFileSync(
    path.join(__dirname, "..", "bull-queue.js"),
    "utf8",
  );

  assert.doesNotMatch(runtime, /require\(["']bull["']\)/);
  assert.doesNotMatch(runtime, /require\(["']sprintf-js["']\)/);
});

// K3: a contract on package.json, the lockfile and the workflows, not runtime logic.
test("published files allowlist ships runtime assets and excludes tests and secrets", () => {
  const files = packageJson.files;
  assert.ok(
    Array.isArray(files),
    "package.json must declare a files allowlist",
  );

  for (const entry of [
    "bull-queue.js",
    "bull-queue.html",
    "lib/",
    "icons/",
    "examples/",
    "docs/*.md",
  ]) {
    assert.ok(files.includes(entry), `files must include ${entry}`);
  }

  // Never publish tests, fixtures (incl. TLS keys), runner scripts, or local
  // editor/agent config.
  for (const entry of files) {
    assert.doesNotMatch(
      entry,
      /^(test|scripts|\.claude|\.github|docs\/superpowers)/,
      `files must not publish ${entry}`,
    );
  }
});

// K3: a contract on package.json, the lockfile and the workflows, not runtime logic.
test("package metadata and documentation files are not executable", () => {
  for (const file of [
    "package.json",
    "package-lock.json",
    "README.md",
    "CHANGELOG.md",
    "CONTRIBUTING.md",
    "SECURITY.md",
  ]) {
    const mode = fs.statSync(path.join(__dirname, "..", file)).mode;
    assert.equal(mode & 0o111, 0, `${file} must not have executable bits`);
  }
});

// K3: a contract on package.json, the lockfile and the workflows, not runtime logic.
test("GitHub automation and security assets exist for publishing", () => {
  for (const file of [
    ".github/workflows/ci.yml",
    ".github/workflows/publish.yml",
    ".github/dependabot.yml",
    ".github/pull_request_template.md",
    ".github/ISSUE_TEMPLATE/bug_report.yml",
    ".github/ISSUE_TEMPLATE/feature_request.yml",
    "CHANGELOG.md",
    "CONTRIBUTING.md",
    "SECURITY.md",
  ]) {
    assert.ok(
      fs.existsSync(path.join(__dirname, "..", file)),
      `${file} missing`,
    );
  }
});

// K3: a contract on package.json, the lockfile and the workflows, not runtime logic.
test("GitHub CI workflow verifies the Node-RED package release contract", () => {
  const ci = read(".github/workflows/ci.yml");

  for (const text of [
    "pull_request:",
    "push:",
    "actions/checkout@",
    "actions/setup-node@",
    "actions/cache@",
    "CACHE_VERSION",
    // The lint job runs on 24.x. The test matrix runs the exact engines floor and the
    // newest LTS line.
    "node-version: 24.x",
    "- 24.0.0",
    "- 26.x",
    "npm ci",
    "npm run test:ci",
    "npm run format:check",
    "npm run lint:md",
    "npm audit --omit=dev --audit-level=moderate",
    "npm pack --dry-run",
  ]) {
    assert.ok(ci.includes(text), `must include ${text}`);
  }
  // A step runs the Markdown lint; a comment that names it does not count.
  assert.match(ci, /^\s+run: npm run lint:md$/m);
  assert.doesNotMatch(
    ci,
    /cache:\s*npm/,
    "CI caches ~/.npm with actions/cache",
  );
  // Both jobs (lint and test) cache ~/.npm with a key that uses CACHE_VERSION.
  const count = (pattern) => (ci.match(pattern) || []).length;
  assert.equal(count(/uses:\s*actions\/cache@/g), 2);
  assert.equal(count(/^\s*path:\s*~\/\.npm\s*$/gm), 2);
  assert.equal(count(/key:.*\$\{\{\s*env\.CACHE_VERSION\s*\}\}/g), 2);
  assert.ok(
    ci.indexOf("npx playwright install") >= 0 &&
      ci.indexOf("npx playwright install") < ci.indexOf("npm run test:ci"),
    "CI installs the Playwright browser before npm run test:ci",
  );
  assert.doesNotMatch(
    ci,
    /node-version:\s*["']?22\b|^\s*-\s+["']?22\b/m,
    "CI must not target retired Node.js 22",
  );
});

// K3: a contract on package.json, the lockfile and the workflows, not runtime logic.
test("GitHub publish workflow uses npm trusted publishing", () => {
  const publish = read(".github/workflows/publish.yml");

  for (const text of [
    "release:",
    "types: [published]",
    "contents: read",
    "id-token: write",
    "actions/setup-node@",
    "node-version: 24.x",
    "registry-url: https://registry.npmjs.org/",
    "npm ci",
    "npx playwright install",
    "npm run test:ci",
    "npm audit --omit=dev --audit-level=moderate",
    "npm pack --dry-run",
    "npm publish --access public",
  ]) {
    assert.ok(publish.includes(text), `must include ${text}`);
  }
  assert.ok(
    publish.indexOf("npx playwright install") <
      publish.indexOf("npm run test:ci"),
    "publish installs the Playwright browser before npm run test:ci",
  );
  assert.match(publish, /timeout-minutes:\s*\d+/);
  assert.doesNotMatch(
    publish,
    /node-version:\s*["']?22\b/,
    "publish must not target retired Node.js 22",
  );
});

// K3: a contract on package.json, the lockfile and the workflows, not runtime logic.
test("no workflow has a scheduled trigger", () => {
  const dir = path.join(__dirname, "..", ".github", "workflows");
  for (const file of fs.readdirSync(dir)) {
    assert.doesNotMatch(
      fs.readFileSync(path.join(dir, file), "utf8"),
      /^\s*schedule:/m,
      `${file} must not have a schedule trigger`,
    );
  }
});

// K3: a contract on package.json, the lockfile and the workflows, not runtime logic.
test("package scripts expose the fast, ci, and full test tiers", () => {
  const { scripts, devDependencies } = JSON.parse(read("package.json"));
  assert.equal(scripts.test, "node --test test/*.test.js");
  // Every Markdown file is linted (config: .markdownlint-cli2.jsonc).
  assert.equal(scripts["lint:md"], "markdownlint-cli2");
  assert.match(
    packageJson.devDependencies["markdownlint-cli2"],
    /^\d+\.\d+\.\d+$/,
    "markdownlint-cli2 is pinned exactly",
  );
  assert.equal(scripts["test:ci"], "node scripts/run-tier.js ci");
  assert.equal(scripts["test:full"], "node scripts/run-tier.js full");
  assert.equal(devDependencies.c8, "12.0.0");
});

// K3: a contract on package.json, the lockfile and the workflows, not runtime logic.
test("Dependabot keeps npm and GitHub Actions dependencies current", () => {
  const dependabot = read(".github/dependabot.yml");

  for (const text of [
    "version: 2",
    'package-ecosystem: "npm"',
    'package-ecosystem: "github-actions"',
    'directory: "/"',
    "interval: weekly",
  ]) {
    assert.ok(dependabot.includes(text), `must include ${text}`);
  }
});

// K3: a contract on package.json, the lockfile and the workflows, not runtime logic.
test("GitHub community templates collect actionable reports", () => {
  const bug = read(".github/ISSUE_TEMPLATE/bug_report.yml");
  const feature = read(".github/ISSUE_TEMPLATE/feature_request.yml");
  const pr = read(".github/pull_request_template.md");

  for (const text of [
    "Node-RED version",
    "Node.js version",
    "Operating system",
    "CPU architecture",
    "BullMQ version",
    "Error message",
    "Deployment",
    "Database server",
    "Database version",
    "Valkey",
    "Node-RED flow that shows the problem",
  ]) {
    assert.ok(bug.includes(text), `must include ${text}`);
  }

  // Version placeholders follow the supported floors and the BullMQ pin.
  const placeholder = (id) =>
    bug.match(
      new RegExp(`id: ${id}\\n(?:[ \\t]+.*\\n)*?[ \\t]+placeholder: "([^"]+)"`),
    )?.[1];
  assert.match(placeholder("node-red-version") ?? "", /^5\./);
  assert.match(placeholder("node-version") ?? "", /^(?:2[4-9]|[3-9]\d)\./);
  assert.equal(placeholder("bullmq-version"), packageJson.dependencies.bullmq);

  for (const text of ["Use case", "Proposed behavior"]) {
    assert.ok(feature.includes(text), `must include ${text}`);
  }

  assert.doesNotMatch(feature, /Alternatives/);

  for (const text of [
    "Summary",
    "Verification",
    "npm test",
    "npm run test:playwright",
    "Documentation",
  ]) {
    assert.ok(pr.includes(text), `must include ${text}`);
  }
});
