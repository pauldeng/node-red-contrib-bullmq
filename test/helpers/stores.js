// Test-side backend adapters, so one integration test body can run against
// both stores. Deliberately small: a suite differs only in how the store is
// started, how a config node points at it, and how an out-of-band inspector
// Queue is built. Everything else in a parameterized test is already
// backend-neutral, and anything that cannot be must say which backend it needs
// rather than quietly skipping.

const { execFile, execFileSync } = require("node:child_process");
const { setTimeout: sleep } = require("node:timers/promises");
const { promisify } = require("node:util");

const { Queue, createPostgresBackend } = require("bullmq");
const Redis = require("ioredis");

const execFileAsync = promisify(execFile);

// The `pg` driver reads libpq's PG* variables (PGSSLMODE, PGOPTIONS, PGSSLNEGOTIATION, ...) for
// every setting a client does not give. A live test must get only the fixture's settings, in
// its fixture clients and in the package under test (in process here; the Node-RED child gets
// the same env without them, test/helpers/node-red.js). Test processes only.
for (const name of Object.keys(process.env)) {
  if (name.startsWith("PG")) delete process.env[name];
}

// Every PostgreSQL fixture docker call is bounded, so a hung daemon fails the test.
const DOCKER_TIMEOUT_MS = 30000;
const DOCKER_PULL_TIMEOUT_MS = 120000; // docker build / pull

// Both images are pinned to an exact release on purpose: a newer patch is a
// deliberate change with its own test run, not a silent one on someone else's
// machine. Redis only ever runs in this container, never from a local binary.
const REDIS_IMAGE = "redis:8.12.2-alpine";
const POSTGRES_IMAGE = "postgres:19.0-alpine";

function commandAvailable(command, args) {
  try {
    execFileSync(command, args, { stdio: "ignore", timeout: 10000 });
    return true;
  } catch {
    return false;
  }
}

function dockerAvailable() {
  return commandAvailable("docker", ["info"]);
}

// --- Redis ------------------------------------------------------------------

async function waitForRedis(port) {
  const deadline = Date.now() + 10000;
  let lastError;

  while (Date.now() < deadline) {
    const client = new Redis({
      host: "127.0.0.1",
      port,
      connectTimeout: 200,
      maxRetriesPerRequest: 1,
      retryStrategy: null,
    });
    client.on("error", () => {});
    try {
      await client.ping();
      client.disconnect();
      return;
    } catch (err) {
      lastError = err;
      client.disconnect();
      await sleep(50);
    }
  }

  throw new Error(`Timed out waiting for Redis: ${lastError.message}`);
}

async function startRedisContainer(requestedPort) {
  const name = `bullmq-redis-test-${process.pid}-${Date.now()}`;
  const publishedPort = requestedPort
    ? `127.0.0.1:${requestedPort}:6379`
    : "127.0.0.1::6379";

  // Declared first (hoisted) so a failed run can clean up what it may have created.
  async function stop() {
    try {
      // -v: the image declares VOLUME /data, so without it every run leaks a volume.
      await execFileAsync("docker", ["rm", "-f", "-v", name], {
        timeout: DOCKER_TIMEOUT_MS,
      });
    } catch {
      // best effort after a failed test
    }
  }

  try {
    await execFileAsync(
      "docker",
      [
        "run",
        "-d",
        "--name",
        name,
        "-p",
        publishedPort,
        REDIS_IMAGE,
        "redis-server",
        "--save",
        "",
        "--appendonly",
        "no",
        "--maxmemory-policy",
        "noeviction",
      ],
      { timeout: DOCKER_PULL_TIMEOUT_MS }, // may pull the image
    );
  } catch (err) {
    await stop(); // the run may still have created the container
    throw err; // the original startup error
  }

  try {
    let port = requestedPort;
    if (!port) {
      const { stdout } = await execFileAsync("docker", ["port", name, "6379"], {
        timeout: DOCKER_TIMEOUT_MS,
      });
      const match = stdout.match(/:(\d+)\s*$/m);
      if (!match) {
        throw new Error(`could not read the published port from: ${stdout}`);
      }
      port = Number(match[1]);
    }
    await waitForRedis(port);
    return { port, stop };
  } catch (err) {
    await stop();
    throw err;
  }
}

// --- PostgreSQL -------------------------------------------------------------

function postgresClient(postgres) {
  // Required lazily: pg is an optional peer dependency, and the Redis half of
  // a parameterized suite must not need it installed.
  const { Client: PgClient } = require("pg");
  return new PgClient({
    host: "127.0.0.1",
    port: postgres.port,
    user: postgres.user,
    password: postgres.password,
    database: postgres.database,
    ssl: false, // plaintext on purpose
  });
}

async function pgIsReadyOnce(name, user, database) {
  try {
    await execFileAsync(
      "docker",
      [
        "exec",
        name,
        "pg_isready",
        "-h",
        "127.0.0.1",
        "-p",
        "5432",
        "-U",
        user,
        "-d",
        database,
        "-t",
        "2",
      ],
      { timeout: 5000 },
    );
    return true;
  } catch {
    return false;
  }
}

// READINESS TRAP: the official image's entrypoint starts the server DURING
// initdb, then restarts it. A probe that succeeds in that window is a false
// ready, and the restart drops the connection moments later. Probing over TCP
// and requiring two consecutive successes straddles the restart.
async function waitForPostgresReady(
  name,
  port,
  user,
  database,
  timeoutMs = 30000,
) {
  const deadline = Date.now() + timeoutMs;
  let consecutive = 0;
  while (Date.now() < deadline) {
    if (await pgIsReadyOnce(name, user, database)) {
      consecutive += 1;
      if (consecutive >= 2) {
        return;
      }
    } else {
      consecutive = 0;
    }
    await sleep(300);
  }
  throw new Error(
    `Timed out waiting for PostgreSQL to become ready on port ${port}`,
  );
}

async function startPostgres() {
  const name = `bullmq-pg-test-${process.pid}-${Date.now()}`;
  const user = "bullmq";
  const password = "bullmqpw";
  const database = "bullmq";

  try {
    await execFileAsync(
      "docker",
      [
        "run",
        "-d",
        "--name",
        name,
        "--shm-size",
        "128mb",
        // Name only: the value travels in the child's environment, so an execFile error message
        // (which prints the arguments) cannot contain it.
        "-e",
        "POSTGRES_PASSWORD",
        "-e",
        `POSTGRES_USER=${user}`,
        "-e",
        `POSTGRES_DB=${database}`,
        // Let Docker choose the host port and then read back the mapping it
        // published. Picking a random port ourselves races anything else on the
        // machine -- a parallel run, or an unrelated local service -- and the
        // container owns the listener until we ask, so there is no window between
        // probing a port and binding it.
        "-p",
        "127.0.0.1::5432",
        POSTGRES_IMAGE,
      ],
      {
        env: { ...process.env, POSTGRES_PASSWORD: password },
        timeout: DOCKER_PULL_TIMEOUT_MS, // may pull the image
      },
    );
  } catch (err) {
    // A failed or timed-out run may still have created the container.
    await stop();
    throw err; // the original startup error
  }

  // -v removes the anonymous volume the postgres image declares for its
  // data directory. Without it every run leaks one, and enough runs fill
  // the host disk -- which surfaces as initdb failing with "No space left
  // on device", not as anything resembling a test problem.
  async function stop() {
    try {
      await execFileAsync("docker", ["rm", "-f", "-v", name], {
        timeout: DOCKER_TIMEOUT_MS,
      });
    } catch {
      // best effort after a failed test
    }
  }

  let port;
  try {
    const { stdout } = await execFileAsync("docker", ["port", name, "5432"], {
      timeout: DOCKER_TIMEOUT_MS,
    });
    // e.g. "127.0.0.1:49154" (possibly several lines, one per family)
    const match = stdout.match(/:(\d+)\s*$/m);
    if (!match) {
      throw new Error(`could not read the published port from: ${stdout}`);
    }
    port = Number(match[1]);
  } catch (err) {
    await stop();
    throw err;
  }

  try {
    await waitForPostgresReady(name, port, user, database);
  } catch (err) {
    await stop();
    throw err;
  }

  return { port, user, password, database, stop };
}

// --- Adapters ---------------------------------------------------------------

const REDIS_ADAPTER = {
  name: "redis",
  unavailable() {
    return dockerAvailable()
      ? undefined
      : "Docker is not available, and the Redis fixture is a container";
  },
  start: startRedisContainer,
  queueConfig(id, name, store, extra = {}) {
    return {
      id,
      type: "bullmq-queue-server",
      name,
      deployment: "single",
      address: "127.0.0.1",
      port: String(store.port),
      ...extra,
    };
  },
  credentials() {
    return {};
  },
  inspectorQueue(name, store) {
    return new Queue(name, {
      connection: {
        host: "127.0.0.1",
        port: store.port,
        // A test inspector gives up after about 10 s without Redis, so a lost store
        // fails the test instead of keeping it (and the teardown) waiting.
        retryStrategy: (times) => (times > 40 ? null : 250),
        // A server that keeps the socket open but stops answering fails the command.
        commandTimeout: 10000,
      },
    });
  },
};

const POSTGRES_ADAPTER = {
  name: "postgres",
  unavailable() {
    if (!dockerAvailable()) {
      return "Docker is not available, and the PostgreSQL fixture is a container";
    }
    try {
      require.resolve("pg");
    } catch {
      return "the optional peer dependency pg is not installed";
    }
    return undefined;
  },
  start: startPostgres,
  queueConfig(id, name, store, extra = {}) {
    return {
      id,
      type: "bullmq-queue-server",
      name,
      backend: "postgres",
      address: "127.0.0.1",
      port: String(store.port),
      database: store.database,
      username: store.user,
      ...extra,
    };
  },
  credentials(store) {
    // The config node's password is a Node-RED credential, so it never
    // travels in the flow itself.
    return { queue: { password: store.password } };
  },
  inspectorQueue(name, store) {
    return new Queue(
      name,
      {
        connection: {
          host: "127.0.0.1",
          port: store.port,
          user: store.user,
          password: store.password,
          database: store.database,
          // An inspector may be built before the flow deploys, so it cannot
          // assume the schema exists yet. Migrating here is safe rather than a
          // race: BullMQ's migrator takes an advisory lock, which
          // test/integration-postgres.test.js proves by migrating a fresh
          // database from four independent backends exactly once.
          migrate: true,
        },
      },
      createPostgresBackend,
    );
  },
};

const ADAPTERS = [REDIS_ADAPTER, POSTGRES_ADAPTER];

module.exports = {
  ADAPTERS,
  POSTGRES_ADAPTER,
  POSTGRES_IMAGE,
  REDIS_ADAPTER,
  dockerAvailable,
  postgresClient,
  startPostgres,
  waitForPostgresReady,
  waitForRedis,
};
