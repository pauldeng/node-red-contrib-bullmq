// TLS evidence for the PostgreSQL backend, on the real Node-RED harness
// (test/helpers/node-red.js), mirroring test/integration-postgres.test.js. One TLS container
// and one Node-RED child serve the file; each test deploys its own flow.
//
// Two things this file proves:
//   1. A job round-trips through the Node-RED nodes over verified TLS using
//      the configured CA credential.
//   2. tlsRejectUnauthorized:true with no CA fails the connection with a
//      clear certificate error rather than silently downgrading to
//      plaintext.

const assert = require("node:assert/strict");
const { execFile } = require("node:child_process");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");
const { promisify } = require("node:util");

const { debug, fence, flow } = require("./helpers/flows");
const {
  createLiveSuite,
  logFence,
  request,
  scope,
  through,
} = require("./helpers/live");
const {
  POSTGRES_ADAPTER,
  dockerAvailable,
  postgresClient,
  waitForPostgresReady,
} = require("./helpers/stores");

const execFileAsync = promisify(execFile);

// Every docker call is bounded, so a hung daemon fails the test instead of hanging it.
const DOCKER_TIMEOUT_MS = 30000;
const DOCKER_BUILD_TIMEOUT_MS = 120000;

async function ignoreFailure(promise) {
  try {
    await promise;
  } catch {
    // best-effort test cleanup
  }
}

const TLS_CERTS_DIR = path.join(__dirname, "deployments", "tls-certs");
const DOCKERFILE = path.join(
  __dirname,
  "deployments",
  "postgres-tls",
  "Dockerfile",
);
const BUILD_CONTEXT = path.join(__dirname, "deployments");

const enabled = process.env.BULLMQ_INTEGRATION_POSTGRES === "1";

// Computed once, lazily, so a disabled run never even shells out to docker.
let skipReason;
if (!enabled) {
  skipReason = "set BULLMQ_INTEGRATION_POSTGRES=1 to run";
} else if (!dockerAvailable()) {
  skipReason = "Docker is not available";
}

// Builds the fixture image (test/deployments/postgres-tls/Dockerfile), runs
// it with TLS turned on, and returns { port, user, password, database, stop }
// mirroring integration-postgres.test.js's startPostgres(). The Dockerfile
// exists (rather than a bind mount) because PostgreSQL refuses to start
// unless its private key is owned by the server user and not group/world
// readable, and a bind-mounted repo file keeps its host ownership.
async function startPostgresTls() {
  const suffix = `${process.pid}-${Date.now()}`;
  const imageTag = `bullmq-pg-tls-test-${suffix}`;
  const containerName = `bullmq-pg-tls-test-${suffix}`;
  const user = "bullmq";
  const password = "bullmqpw";
  const database = "bullmq";

  await execFileAsync(
    "docker",
    ["build", "-f", DOCKERFILE, "-t", imageTag, BUILD_CONTEXT],
    { timeout: DOCKER_BUILD_TIMEOUT_MS },
  );

  async function removeImage() {
    await ignoreFailure(
      execFileAsync("docker", ["rmi", "-f", imageTag], {
        timeout: DOCKER_TIMEOUT_MS,
      }),
    );
  }

  try {
    await execFileAsync(
      "docker",
      [
        "run",
        "-d",
        "--name",
        containerName,
        "--shm-size",
        "128mb",
        // Name only: the value travels in the child's environment, so an execFile error
        // message (which prints the arguments) cannot contain it.
        "-e",
        "POSTGRES_PASSWORD",
        "-e",
        `POSTGRES_USER=${user}`,
        "-e",
        `POSTGRES_DB=${database}`,
        "-p",
        "127.0.0.1::5432",
        imageTag,
        "-c",
        "ssl=on",
        "-c",
        "ssl_cert_file=/etc/postgresql/tls/server.crt",
        "-c",
        "ssl_key_file=/etc/postgresql/tls/server.key",
      ],
      {
        env: { ...process.env, POSTGRES_PASSWORD: password },
        timeout: DOCKER_TIMEOUT_MS,
      },
    );
  } catch (err) {
    // A failed or timed-out run may still have created the container.
    await stop();
    throw err; // the original startup error
  }

  // Independent teardown steps: a failing container removal must not skip
  // the image removal, and vice versa.
  async function stop() {
    try {
      await ignoreFailure(
        execFileAsync("docker", ["rm", "-f", "-v", containerName], {
          timeout: DOCKER_TIMEOUT_MS,
        }),
      );
    } finally {
      await removeImage();
    }
  }

  let port;
  try {
    const { stdout } = await execFileAsync(
      "docker",
      ["port", containerName, "5432"],
      { timeout: DOCKER_TIMEOUT_MS },
    );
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
    await waitForPostgresReady(containerName);
  } catch (err) {
    await stop();
    throw err;
  }

  return { port, user, password, database, stop };
}

const { liveTest } = createLiveSuite(() => startPostgresTls());

// The config node's password and CA are Node-RED credentials, so they travel in the deploy body
// and never in the flow itself. `ca: false` leaves the CA out.
function tlsQueueNode(store, id, name, { ca = true, verify = true } = {}) {
  return {
    ...POSTGRES_ADAPTER.queueConfig(id, name, store, {
      tls: true,
      ...(verify ? {} : { tlsRejectUnauthorized: false }),
    }),
    credentials: {
      ...POSTGRES_ADAPTER.credentials(store).queue,
      ...(ca
        ? {
            tlsCa: fs.readFileSync(path.join(TLS_CERTS_DIR, "ca.crt"), "utf8"),
          }
        : {}),
    },
  };
}

const status = (id, text) => (s, rec) => rec.id === id && s.text === text;

liveTest(
  "PostgreSQL TLS",
  "PostgreSQL backend over verified TLS: a job round-trips through the Node-RED nodes",
  { skip: skipReason },
  async ({ store, nr }) => {
    const $ = scope("tlsok");
    const start = nr.mark();
    await nr.deploy(
      flow(
        tlsQueueNode(store, $("queue"), "pgtlscasts"),
        through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
        {
          id: $("run"),
          type: "bullmq run",
          queue: $("queue"),
          completionMode: "manual",
          ackTimeout: 300000,
          concurrency: 1,
          wires: [[$("complete")]],
        },
        {
          id: $("complete"),
          type: "bullmq job",
          action: "complete",
          wires: [[$("job-out")]],
        },
        debug($("job-out")),
      ),
    );

    // Armed before the add, with its own deadline from the add.
    const [completed, added] = await Promise.all([
      nr.waitFor("debug", (d) => d.id === $("job-out"), { ms: 10000 }),
      request(nr, $, "cmd", {
        cmd: "add",
        payload: "postgres tls payload",
        jobopts: { removeOnComplete: true },
      }),
    ]);
    assert.equal(added.payload.name, "default");
    assert.equal(completed.data.msg.payload, "postgres tls payload");

    // The backend must actually be connected over TLS, not merely appear to work.
    // The latest status of the cmd node, not any earlier one, must be "connected".
    const latest = nr
      .history(start)
      .filter((rec) => rec.kind === "status" && rec.id === $("cmd"))
      .at(-1);
    assert.equal(
      latest?.data.text,
      "connected",
      "the backend must be connected over TLS, not merely appear to work",
    );
    assert.ok(
      (await tlsSessions(store)) > 0,
      "the Node-RED backend must hold TLS sessions on the server",
    );
  },
);

// The server's own view of its sessions: this package's connections (never the plain `pg`
// client used here) are TLS sessions. A plaintext downgrade would leave none.
async function tlsSessions(store) {
  const client = postgresClient(store);
  await client.connect();
  try {
    const { rows } = await client.query(
      `SELECT count(*)::int AS tls_sessions
         FROM pg_stat_ssl s JOIN pg_stat_activity a ON a.pid = s.pid
        WHERE s.ssl AND a.usename = $1 AND a.pid <> pg_backend_pid()`,
      [store.user],
    );
    return rows[0].tls_sessions;
  } finally {
    await client.end();
  }
}

liveTest(
  "PostgreSQL TLS",
  "PostgreSQL backend over TLS: with Verify TLS off and no CA, a self-signed server is accepted and the connection stays encrypted",
  { skip: skipReason },
  async ({ store, nr }) => {
    const $ = scope("tlsnoverify");
    await nr.deploy(
      flow(
        tlsQueueNode(store, $("queue"), "pgtlsnoverifycasts", {
          ca: false,
          verify: false,
        }),
        through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
      ),
    );
    const added = await request(nr, $, "cmd", {
      cmd: "add",
      payload: "unverified tls payload",
    });
    const read = await request(nr, $, "cmd", {
      cmd: "getJob",
      jobId: added.payload.id,
    });
    assert.equal(read.payload.data.payload, "unverified tls payload");
    assert.ok(
      (await tlsSessions(store)) > 0,
      "skipping verification must not turn TLS off",
    );
  },
);

liveTest(
  "PostgreSQL TLS",
  "PostgreSQL backend over TLS: a missing CA with tlsRejectUnauthorized on fails with a clear certificate error, not a silent plaintext downgrade",
  { skip: skipReason },
  async ({ store, nr }) => {
    // tlsRejectUnauthorized defaults to true and no tlsCa credential is supplied, so Node
    // verifies the self-signed fixture cert against the system trust store and must fail --
    // this is the negative half of the quality gate: "a wrong or missing CA with
    // tlsRejectUnauthorized on fails to connect with a clear error rather than silently
    // downgrading".
    const $ = scope("tlsnoca");
    const start = nr.mark();
    await nr.deploy(
      flow(
        tlsQueueNode(store, $("queue"), "pgtlsbadcacasts", { ca: false }),
        through($, "cmd", { type: "bullmq cmd", queue: $("queue") }),
        fence($("fence")),
      ),
    );

    // The real message node-postgres/OpenSSL produce for this exact fixture, reproduced
    // verbatim by manually connecting a bare pg.Client with { rejectUnauthorized: true } and
    // no ca against this same container -- not hand-written. Proves a genuine TLS handshake
    // was attempted and rejected, which rules out a silent plaintext fallback: a plaintext
    // connection would never reach certificate verification at all.
    const reported = await nr.waitFor("error", (line) =>
      line.includes("[bullmq-queue-server:pgtlsbadcacasts]"),
    );
    assert.match(
      reported.data,
      /unable to verify the first certificate/,
      "must fail on certificate verification, not merely 'unreachable'",
    );
    await nr.waitFor("status", status($("cmd"), "disconnected"));
    // Status records come over /comms and log lines over stdout: the fence closes the window
    // on the log stream (see logFence).
    const settled = await logFence(nr, $("fence"));
    const never = nr
      .history(start, settled)
      .filter((rec) => rec.kind === "status" && rec.id === $("cmd"))
      .filter((rec) => rec.data.text === "connected");
    assert.deepEqual(
      never,
      [],
      "an unverifiable self-signed cert must never settle as connected",
    );
    // A plain message, not an error object: the verbose child logger prints an object's stack.
    assert.ok(
      !nr
        .history(start, settled)
        .some((rec) => rec.kind === "log" && /^\s+at /.test(rec.data)),
      "the report must be a message, not a stack trace",
    );
    // Every error-level line since the deploy, whatever node it names.
    const errors = nr
      .history(start, settled)
      .filter((rec) => rec.kind === "log" && /\[error\]/.test(rec.data));
    assert.equal(
      errors.length,
      1,
      `exactly one actionable report, not a stack trace: ${errors.map((r) => r.data).join("\n")}`,
    );
    assert.ok(
      errors[0].data.includes("[bullmq-queue-server:pgtlsbadcacasts]"),
      "the report comes from the config node",
    );
  },
);
