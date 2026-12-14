const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");

const repoRoot = path.join(__dirname, "..");

function read(relativePath) {
  return fs.readFileSync(path.join(repoRoot, relativePath), "utf8");
}

function exists(relativePath) {
  return fs.existsSync(path.join(repoRoot, relativePath));
}

// K3: a contract on the Docker fixture files and the matrix runner, not runtime logic.
test("package exposes a Docker deployment matrix test command", () => {
  const packageJson = require("../package.json");

  assert.equal(
    packageJson.scripts?.["test:deployments"],
    "node scripts/run-deployment-tests.js",
  );
  assert.ok(exists("scripts/run-deployment-tests.js"));
});

// K3: a contract on the Docker fixture files and the matrix runner, not runtime logic.
test("Docker deployment fixtures cover Redis topologies and PostgreSQL", () => {
  const requiredFiles = [
    "test/deployments/single-noauth/compose.yml",
    "test/deployments/single-auth/compose.yml",
    "test/deployments/single-auth/redis.conf",
    "test/deployments/single-tls/compose.yml",
    "test/deployments/single-tls/redis.conf",
    "test/deployments/cluster-auth/compose.yml",
    "test/deployments/cluster-auth/redis-7000.conf",
    "test/deployments/cluster-auth/redis-7001.conf",
    "test/deployments/cluster-tls/compose.yml",
    "test/deployments/cluster-tls/redis-17002.conf",
    "test/deployments/cluster-tls/redis-17003.conf",
    "test/deployments/sentinel-auth/compose.yml",
    "test/deployments/sentinel-auth/redis-master.conf",
    "test/deployments/sentinel-auth/redis-replica-6380.conf",
    "test/deployments/sentinel-auth/redis-replica-6381.conf",
    "test/deployments/sentinel-tls/compose.yml",
    "test/deployments/sentinel-tls/redis-master.conf",
    "test/deployments/sentinel-tls/redis-replica-16385.conf",
    "test/deployments/sentinel-tls/redis-replica-16386.conf",
    "test/deployments/postgres-plain/compose.yml",
    "test/deployments/postgres-tls/compose.yml",
    "test/deployments/postgres-tls/Dockerfile",
    "test/deployments/tls-certs/ca.crt",
    "test/deployments/tls-certs/redis.crt",
    "test/deployments/tls-certs/redis.key",
  ];

  for (const file of requiredFiles) {
    assert.ok(exists(file), `${file} missing`);
  }

  assert.match(read("test/deployments/cluster-auth/compose.yml"), /CLUSTER/);
  assert.match(read("test/deployments/cluster-tls/compose.yml"), /--tls/);
  assert.match(read("test/deployments/sentinel-auth/compose.yml"), /sentinel/i);
  assert.match(read("test/deployments/sentinel-tls/compose.yml"), /tls-port/);
  assert.match(
    read("test/deployments/postgres-plain/compose.yml"),
    /postgres/i,
  );
  assert.match(read("test/deployments/postgres-tls/compose.yml"), /ssl=on/);
});

// K3: a contract on the Docker fixture files and the matrix runner, not runtime logic.
test("Docker Redis fixtures use BullMQ production-safe memory policy", () => {
  for (const file of [
    "test/deployments/single-noauth/compose.yml",
    "test/deployments/single-auth/redis.conf",
    "test/deployments/single-tls/redis.conf",
    "test/deployments/cluster-auth/redis-7000.conf",
    "test/deployments/cluster-auth/redis-7001.conf",
    "test/deployments/cluster-tls/redis-17002.conf",
    "test/deployments/cluster-tls/redis-17003.conf",
    "test/deployments/sentinel-auth/redis-master.conf",
    "test/deployments/sentinel-auth/redis-replica-6380.conf",
    "test/deployments/sentinel-auth/redis-replica-6381.conf",
    "test/deployments/sentinel-tls/redis-master.conf",
    "test/deployments/sentinel-tls/redis-replica-16385.conf",
    "test/deployments/sentinel-tls/redis-replica-16386.conf",
  ]) {
    assert.match(read(file), /maxmemory-policy[\s-]+noeviction/);
  }
});

// K3: a contract on the Docker fixture files and the matrix runner, not runtime logic.
test("Docker deployment fixtures avoid common local Redis host ports", () => {
  const fixtureText = [
    "test/deployments/single-noauth/compose.yml",
    "test/deployments/single-auth/compose.yml",
    "test/deployments/single-tls/compose.yml",
    "test/deployments/cluster-auth/compose.yml",
    "test/deployments/cluster-auth/redis-7000.conf",
    "test/deployments/cluster-auth/redis-7001.conf",
    "test/deployments/cluster-tls/compose.yml",
    "test/deployments/cluster-tls/redis-17002.conf",
    "test/deployments/cluster-tls/redis-17003.conf",
    "test/deployments/sentinel-auth/compose.yml",
    "test/deployments/sentinel-auth/redis-master.conf",
    "test/deployments/sentinel-auth/redis-replica-6380.conf",
    "test/deployments/sentinel-auth/redis-replica-6381.conf",
    "test/deployments/sentinel-tls/compose.yml",
    "test/deployments/sentinel-tls/redis-master.conf",
    "test/deployments/sentinel-tls/redis-replica-16385.conf",
    "test/deployments/sentinel-tls/redis-replica-16386.conf",
  ]
    .map(read)
    .join("\n");

  assert.doesNotMatch(fixtureText, /127\.0\.0\.1:6379:6379/);
  assert.doesNotMatch(fixtureText, /^port 6379$/m);
  assert.match(fixtureText, /BULLMQ_SINGLE_NOAUTH_PORT:-16379/);
  assert.match(fixtureText, /BULLMQ_SINGLE_AUTH_PORT:-16380/);
});

// K3: a contract on the Docker fixture files and the matrix runner, not runtime logic.
test("Docker runner keeps AWS MemoryDB optional and environment-only", () => {
  const runner = read("scripts/run-deployment-tests.js");

  // The deployments the runner iterates are exactly the ones the tier manifest requires.
  const defined = require("../scripts/run-deployment-tests.js")
    .buildDeployments()
    .map((deployment) => deployment.name);
  assert.deepEqual(
    defined.sort(),
    [...require("./required-cases.json").deployments].sort(),
    "the runner and test/required-cases.json name the same deployments",
  );

  assert.match(runner, /MEMORYDB_ENABLED/);
  assert.match(runner, /BULLMQ_BACKEND/);
  assert.match(runner, /deployment\.build \? \["--build"\]/);
  assert.match(runner, /MEMORYDB_ENDPOINT/);
  assert.match(runner, /MEMORYDB_PASSWORD/);
  assert.doesNotMatch(runner, /clustercfg\.memdb\.bchgcd/);
});

// K3: a contract on the Docker fixture files and the matrix runner, not runtime logic.
test("Docker fixtures and the local test stores use the pinned images", () => {
  // Each image declaration is checked on its own, so one file that drifts to
  // another tag (redis:8-alpine, postgres:latest) fails this test.
  const deployments = fs
    .readdirSync(path.join(repoRoot, "test/deployments"), {
      withFileTypes: true,
    })
    .filter((entry) => entry.isDirectory())
    .map((entry) => entry.name);
  let checked = 0;
  for (const name of deployments) {
    const file = `test/deployments/${name}/compose.yml`;
    if (!exists(file)) continue;
    for (const [, image] of read(file).matchAll(/^\s*image:\s*(.+)$/gm)) {
      const pin = name.startsWith("postgres")
        ? "postgres:19.0-alpine"
        : "redis:8.12.2-alpine";
      assert.ok(image.trim().endsWith(`${pin}}`), `${file}: ${image}`);
      checked += 1;
    }
  }
  assert.ok(checked >= 20, `only ${checked} compose images checked`);

  const from = [
    ...read("test/deployments/postgres-tls/Dockerfile").matchAll(
      /^FROM\s+(.+)$/gm,
    ),
  ].map((match) => match[1].trim());
  assert.deepEqual(from, ["postgres:19.0-alpine"]);

  const stores = read("test/helpers/stores.js");
  assert.match(stores, /^const REDIS_IMAGE = "redis:8\.12\.2-alpine";$/m);
  assert.match(stores, /^const POSTGRES_IMAGE = "postgres:19\.0-alpine";$/m);
  // Redis runs only in the container: no local redis-server binary is started.
  assert.doesNotMatch(
    stores,
    /(?:commandAvailable|spawn|execFile(?:Sync|Async)?)\(\s*["']redis-server["']/,
  );
});

// K3: a contract on the Docker fixture files and the matrix runner, not runtime logic.
test("plain-text Redis Cluster fixture acknowledges its unauthenticated bus port", () => {
  // Redis 8.12 refuses to start a cluster node whose bus port has no TLS unless
  // cluster-bus-port-protected-mode is off. The fixture binds to 127.0.0.1.
  for (const file of [
    "test/deployments/cluster-auth/redis-7000.conf",
    "test/deployments/cluster-auth/redis-7001.conf",
  ]) {
    const conf = read(file);
    assert.match(conf, /^bind 127\.0\.0\.1$/m, file);
    assert.match(conf, /^cluster-bus-port-protected-mode no$/m, file);
  }
});
