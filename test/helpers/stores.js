// Test-side backend adapters, so one integration test body can run against
// both stores. Deliberately small: a suite differs only in how the store is
// started, how a config node points at it, and how an out-of-band inspector
// Queue is built. Everything else in a parameterized test is already
// backend-neutral, and anything that cannot be must say which backend it needs
// rather than quietly skipping.

const { execFile, execFileSync, spawn } = require("node:child_process");
const { once } = require("node:events");
const readline = require("node:readline");
const { promisify } = require("node:util");

const { Queue, createPostgresBackend } = require("bullmq");
const Redis = require("ioredis");

const { childEnv } = require("./node-red");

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
const REMOVE_TIMEOUT_MS = 10000; // docker rm -f: two tries stay far inside a supervisor shutdown
// NODE_DEBUG=child_process prints a spawn's environment: a docker call gets the same filtered
// environment as a Node-RED child (no deployment credential, PG*, DEBUG), PATH and DOCKER_* kept.
const DOCKER_ENV = childEnv();
const DOCKER_PULL_TIMEOUT_MS = 120000; // docker build / pull

// Both images are pinned to an exact release on purpose: a newer patch is a
// deliberate change with its own test run, not a silent one on someone else's
// machine. Redis only ever runs in this container, never from a local binary.
const REDIS_IMAGE = "redis:8.12.2-alpine";
const POSTGRES_IMAGE = "postgres:19.0-alpine";

// Removes a container and its anonymous volume (-v: the images declare VOLUME, so without it every
// run leaks one). A failed removal is retried once and then reported on stderr by name only, so a
// leaked container is visible. Resolves to false when it is still there (a container that does
// not exist counts as removed).
async function removeContainer(name) {
  for (const attempt of [1, 2]) {
    try {
      await execFileAsync("docker", ["rm", "-f", "-v", name], {
        timeout: REMOVE_TIMEOUT_MS,
        env: DOCKER_ENV,
      });
      return true;
    } catch (err) {
      if (/No such container/i.test(err.stderr ?? "")) {
        return true;
      }
      console.error(
        `container ${name} was not removed${attempt === 1 ? ", retrying" : ""}`,
      );
    }
  }
  return false;
}

function commandAvailable(command, args) {
  try {
    execFileSync(command, args, {
      stdio: "ignore",
      timeout: 10000,
      env: DOCKER_ENV,
    });
    return true;
  } catch {
    return false;
  }
}

function dockerAvailable() {
  return commandAvailable("docker", ["info"]);
}

// --- Redis ------------------------------------------------------------------

// Resolves when a line of the container's log (stdout and stderr, from the start) satisfies
// `isReady`: the server announces its own readiness, so nothing polls. Rejects when the
// container's log ends first, or after `timeoutMs`.
async function waitForLog(name, isReady, what, timeoutMs = 30000) {
  const child = spawn(
    "sh",
    ["-c", 'exec docker logs --follow "$1" 2>&1', "sh", name],
    {
      stdio: ["ignore", "pipe", "ignore"],
      env: DOCKER_ENV,
      signal: AbortSignal.timeout(timeoutMs),
    },
  );
  child.on("error", () => {}); // the deadline aborts the child; the log then ends
  const lines = readline.createInterface({ input: child.stdout });
  try {
    for await (const line of lines) {
      if (isReady(line)) {
        return;
      }
    }
  } finally {
    lines.close();
    child.kill();
  }
  throw new Error(
    `${what} was not ready within ${timeoutMs} ms (see docker logs ${name})`,
  );
}

// Redis prints this once the listener is up.
function waitForRedis(name) {
  return waitForLog(
    name,
    (line) => line.includes("Ready to accept connections"),
    "Redis",
  );
}

// `lifecycle.before(name)` runs synchronously before `docker run` (it may throw, to refuse the
// start): a supervisor records the name there, so it can remove the container however the start
// ends.
async function startRedisContainer(requestedPort, lifecycle) {
  const name = `bullmq-redis-test-${process.pid}-${Date.now()}`;
  lifecycle?.before(name);
  const publishedPort = requestedPort
    ? `127.0.0.1:${requestedPort}:6379`
    : "127.0.0.1::6379";

  // With a lifecycle the supervisor removes every recorded name once, in parallel: a start that
  // fails or is interrupted must not retry the removal itself.
  const stop = () => (lifecycle ? undefined : removeContainer(name));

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
      { env: DOCKER_ENV, timeout: DOCKER_PULL_TIMEOUT_MS }, // may pull the image
    );
  } catch (err) {
    await stop(); // the run may still have created the container
    throw err; // the original startup error
  }

  try {
    let port = requestedPort;
    if (!port) {
      const { stdout } = await execFileAsync("docker", ["port", name, "6379"], {
        env: DOCKER_ENV,
        timeout: DOCKER_TIMEOUT_MS,
      });
      const match = stdout.match(/:(\d+)\s*$/m);
      if (!match) {
        throw new Error(`could not read the published port from: ${stdout}`);
      }
      port = Number(match[1]);
    }
    await waitForRedis(name);
    return { port, stop };
  } catch (err) {
    await stop();
    throw err;
  }
}

// --- PostgreSQL -------------------------------------------------------------

// A PostgreSQL schema built the way BullMQ's migrator builds it, but stopped after migration
// `upTo`: the real SQL of migrations 1..upTo and their real ledger rows, so the functions are
// those of that release too, not only the ledger. (Migrating fully and deleting ledger rows
// would leave 0005 and 0006 in the functions, and the notice could not tell the lie from the
// truth.) MIGRATIONS is not public API; test/schema-notice.test.js fails first if it moves.
async function buildSchemaAt(client, schema, upTo) {
  const { MIGRATIONS } = require("bullmq/dist/cjs/postgres/migrations");
  await client.query("BEGIN");
  await client.query(`CREATE SCHEMA "${schema}"`);
  await client.query(`SET LOCAL search_path TO "${schema}"`);
  await client.query(
    `CREATE TABLE migration (version integer PRIMARY KEY, name text NOT NULL,
       min_client_version integer NOT NULL, applied_at timestamptz NOT NULL DEFAULT now())`,
  );
  for (const m of MIGRATIONS.filter((m) => m.version <= upTo)) {
    await client.query(m.load());
    await client.query(
      "INSERT INTO migration (version, name, min_client_version) VALUES ($1, $2, $3)",
      [m.version, m.name, m.minClientVersion],
    );
  }
  await client.query("COMMIT");
}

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

// READINESS TRAP: the official image's entrypoint starts a temporary server DURING initdb
// (it logs "database system is ready to accept connections" too, but listens on the unix socket
// only), stops it, then starts the real one. Count only the ready line that follows
// "PostgreSQL init process complete".
function waitForPostgresReady(name, timeoutMs = 30000) {
  let initialized = false;
  return waitForLog(
    name,
    (line) => {
      if (line.includes("PostgreSQL init process complete")) {
        initialized = true;
      }
      return (
        initialized &&
        line.includes("database system is ready to accept connections")
      );
    },
    "PostgreSQL",
    timeoutMs,
  );
}

// `passwordFile` (a mode 0600 file holding the line POSTGRES_PASSWORD=<value>) gives the container
// its credential through `docker run --env-file`, so the value is in no argument, no environment
// and no spawn diagnostic. Without it the fixed test password goes through the environment.
async function startPostgres(passwordFile, lifecycle) {
  const name = `bullmq-pg-test-${process.pid}-${Date.now()}`;
  lifecycle?.before(name);
  const user = "bullmq";
  const database = "bullmq";
  // With a lifecycle the supervisor removes every recorded name once, in parallel: a start that
  // fails or is interrupted must not retry the removal itself.
  const stop = () => (lifecycle ? undefined : removeContainer(name));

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
        // Name only (or a file): an execFile error message prints the arguments, so it can
        // never contain the value.
        ...(passwordFile
          ? ["--env-file", passwordFile]
          : ["-e", "POSTGRES_PASSWORD"]),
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
        env: passwordFile
          ? DOCKER_ENV
          : { ...DOCKER_ENV, POSTGRES_PASSWORD: "bullmqpw" },
        timeout: DOCKER_PULL_TIMEOUT_MS, // may pull the image
      },
    );
  } catch (err) {
    // A failed or timed-out run may still have created the container.
    await stop();
    throw err; // the original startup error
  }

  let port;
  try {
    const { stdout } = await execFileAsync("docker", ["port", name, "5432"], {
      env: DOCKER_ENV,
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
    await waitForPostgresReady(name);
  } catch (err) {
    await stop();
    throw err;
  }

  return {
    port,
    user,
    password: passwordFile ? undefined : "bullmqpw",
    database,
    stop,
  };
}

// --- Events subscription observers --------------------------------------------
// QueueEvents reads the stream from "$" (Redis) or from the newest event id at its first read
// (PostgreSQL), and becomes ready before that read has started, so an event written in between
// is lost. Each observer reports, from the server's side, that the read is live for one queue:
// `isLive(queue)` is true once the consumer is blocked in XREAD (Redis: CLIENT LIST, the
// connection named "<prefix>:<base64 queue>:qe" has cmd=xread and the blocked flag), or has
// subscribed with LISTEN after resolving its cursor (PostgreSQL: pg_stat_activity, the
// connection whose application_name is "<queue>:qe" last ran LISTEN bullmq_events).
// `client` is an ioredis Redis or Cluster connection, or a connected pg Client; close() ends it.
//
// Why the criterion differs on a Redis Cluster. QueueEvents names its connection with
// CLIENT SETNAME, and on a Cluster client that command goes to ONE node picked at random, while
// the blocking XREAD goes to the master that owns the slot of the events stream key
// (`<prefix>:<queue>:events`) over that node's own, unnamed connection. So a name check is right
// where there is one connection (single, Sentinel: SETNAME and XREAD share it; PostgreSQL: one
// LISTEN connection that carries the name) and wrong on a cluster, where it passes only when
// SETNAME happened to land on the slot owner. On a cluster the observer therefore looks, on the
// slot owner only, for any connection blocked in XREAD. That is exact enough because the
// deployment test gives each Node-RED child a fresh Docker topology and deploys ONE events node
// (workers block in BZPOPMIN, not XREAD, and the key's hash tag puts every queue of the
// prefix on that one master, so a second QueueEvents would be a second blocked XREAD there).
// Pass `prefix` (the cluster's hash-tagged key prefix) to select this mode.

async function slotOwner(client, key) {
  const masters = client.nodes("master");
  if (masters.length === 0) {
    throw new Error("the observer's Cluster client knows no master node");
  }
  const slot = await masters[0].cluster("KEYSLOT", key);
  const ranges = await masters[0].cluster("SLOTS"); // [[from, to, [ip, port, id, ...], ...replicas]]
  const range = ranges.find(([from, to]) => from <= slot && slot <= to);
  if (!range) {
    throw new Error(`no node of the cluster serves slot ${slot} (${key})`);
  }
  const owner = range[2][2];
  const ids = await Promise.all(masters.map((node) => node.cluster("MYID")));
  if (!ids.includes(owner)) {
    throw new Error(
      `slot ${slot} (${key}) is owned by node ${owner}, which is not among the observer's known masters (${ids.join(", ")})`,
    );
  }
  return masters[ids.indexOf(owner)];
}

// A bounded retry: an observer whose store stopped must fail, not reconnect forever.
const BOUNDED_RETRY = (times) => (times > 20 ? null : 250);

// Waits (up to 10 s) for an ioredis Redis or Cluster connection to be ready, then returns its
// observer; a connection that cannot become ready is disconnected and its error thrown. The
// error listener keeps a later failure of a stopped store from crashing the runner.
async function readyRedisObserver(client, options) {
  try {
    await once(client, "ready", { signal: AbortSignal.timeout(10000) });
  } catch (err) {
    client.disconnect();
    throw err;
  }
  client.on("error", () => {});
  return redisEventsObserver(client, options);
}

// The error text of a server that has no CLIENT LIST (AWS MemoryDB) or does not allow it.
// Any other error is a real failure and must not be taken for "unsupported".
const CLIENT_LIST_UNSUPPORTED =
  /unknown command|unsupported|not supported|NOPERM/i;

// `blocked` is the number of blocked clients (workers and events readers of the test's flow)
// that INFO must show when CLIENT LIST is unsupported (AWS MemoryDB). That fallback cannot name
// the queue, so it counts every blocked client of the data nodes.
function redisEventsObserver(client, { prefix = "{bull}", blocked = 1 } = {}) {
  const isCluster = Boolean(client.nodes);
  const blockedXread = (line, name) => {
    const field = (key) => line.match(new RegExp(`(?:^| )${key}=(\\S*)`))?.[1];
    return (
      (name === undefined || field("name")?.endsWith(name)) &&
      field("cmd") === "xread" &&
      field("flags")?.includes("b")
    );
  };
  return {
    async isLive(queue) {
      let node = client;
      let name = `:${Buffer.from(queue).toString("base64")}:qe`;
      if (isCluster) {
        node = await slotOwner(client, `${prefix}:${queue}:events`);
        name = undefined;
      }
      let list;
      try {
        list = await node.client("LIST");
      } catch (err) {
        if (!CLIENT_LIST_UNSUPPORTED.test(err.message)) {
          throw err;
        }
        let total = 0;
        for (const dataNode of isCluster ? client.nodes("all") : [client]) {
          const info = await dataNode.info("clients");
          total += Number(info.match(/^blocked_clients:(\d+)/m)?.[1] ?? 0);
        }
        return total >= blocked;
      }
      return list.split("\n").some((line) => blockedXread(line, name));
    },
    async close() {
      client.disconnect();
    },
  };
}

// `client` is a pg Client that is not yet connected: it is connected here, with an error
// listener that keeps a stopped store from crashing the runner.
async function connectedPostgresObserver(client) {
  client.on("error", () => {});
  try {
    await client.connect();
  } catch (err) {
    await client.end();
    throw err;
  }
  return postgresEventsObserver(client);
}

function postgresEventsObserver(client) {
  return {
    async isLive(queue) {
      const { rowCount } = await client.query(
        "SELECT 1 FROM pg_stat_activity WHERE application_name = $1 AND query LIKE '%LISTEN bullmq_events%'",
        [`${queue}:qe`],
      );
      return rowCount > 0;
    },
    async close() {
      await client.end();
    },
  };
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
  async eventsObserver(store) {
    return readyRedisObserver(
      new Redis({
        host: "127.0.0.1",
        port: store.port,
        maxRetriesPerRequest: 1,
        retryStrategy: BOUNDED_RETRY,
      }),
    );
  },
  // Client connections the server holds, not counting this one: the producer connection of a
  // flow is shared, so this count does not grow with the number of bullmq cmd nodes.
  async connectionCount(store) {
    const client = new Redis({
      host: "127.0.0.1",
      port: store.port,
      maxRetriesPerRequest: 1,
      retryStrategy: BOUNDED_RETRY,
    });
    client.on("error", () => {});
    try {
      const list = await client.client("LIST");
      return list.split("\n").filter(Boolean).length - 1;
    } finally {
      // Closed and awaited, so a later probe never counts this one.
      try {
        await client.quit();
      } catch {
        client.disconnect();
      }
    }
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
  async eventsObserver(store) {
    return connectedPostgresObserver(postgresClient(store));
  },
  // Sessions of the store's database, not counting this one (see the Redis adapter).
  async connectionCount(store) {
    const client = postgresClient(store);
    await client.connect();
    try {
      const { rows } = await client.query(
        "SELECT count(*) AS n FROM pg_stat_activity WHERE datname = $1 AND backend_type = 'client backend' AND pid <> pg_backend_pid()",
        [store.database],
      );
      return Number(rows[0].n);
    } finally {
      await client.end();
    }
  },
  // The application_name of each client session of the store's database, sorted, not counting
  // this one: BullMQ names the Worker's and the QueueEvents' LISTEN sessions, and a pool session
  // has no name.
  async sessionNames(store) {
    const client = postgresClient(store);
    await client.connect();
    try {
      const { rows } = await client.query(
        "SELECT application_name FROM pg_stat_activity WHERE datname = $1 AND backend_type = 'client backend' AND pid <> pg_backend_pid() ORDER BY 1",
        [store.database],
      );
      return rows.map((row) => row.application_name);
    } finally {
      await client.end();
    }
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
  CLIENT_LIST_UNSUPPORTED,
  ADAPTERS,
  POSTGRES_ADAPTER,
  POSTGRES_IMAGE,
  buildSchemaAt,
  REDIS_ADAPTER,
  dockerAvailable,
  postgresClient,
  removeContainer,
  BOUNDED_RETRY,
  connectedPostgresObserver,
  readyRedisObserver,
  startPostgres,
  waitForPostgresReady,
  waitForRedis,
};
