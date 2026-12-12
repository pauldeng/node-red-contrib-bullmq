# Testing

## Fast Local Tests

```sh
npm test
npm run format:check
```

`npm test` runs built-in `node:test` suites for package metadata, connection normalization, Job Scheduler commands, command dispatch, editor surface, registration, resource shutdown, async style, telemetry wiring, Docker fixture contracts, docs, and examples. The lifecycle checks live in `test/shutdown.test.js`; bounded-close implementation constraints live in `test/async-style.test.js`. `npm run format:check` runs Prettier. CI gates both on every pull request.

## Node-RED Runtime Tests

Use `node-red-node-test-helper` for flow-level tests. Runtime coverage should load actual Node-RED flows for:

- `bullmq cmd` success and failure paths;
- `bullmq run` immediate and manual modes;
- `bullmq job` acknowledgement actions;
- `bullmq events`;
- `bullmq flow`;
- BullMQ v6 Job Scheduler commands.

The local Redis/PostgreSQL integration suite is opt-in:

```sh
npm run test:integration
```

It sets `BULLMQ_INTEGRATION=1` and runs `test/integration-harness.test.js` and
`test/integration-standalone.test.js`. Each backend-neutral flow runs against a
temporary Redis container and a
temporary PostgreSQL container; Redis runs only in the container, never from a
local `redis-server`. The images are pinned to exact releases on purpose
(`redis:8.12.2-alpine`, `postgres:19.0-alpine`), in `test/helpers/stores.js`
and the Docker deployment fixtures; a newer patch is a deliberate change. When
Docker is not available, its tests are reported as skipped with the reason
rather than silently omitted.

`test/integration-harness.test.js` runs Node-RED as a real child process
(`test/helpers/node-red.js`); it has the manual acknowledgement flow so far.
`stop()` sends SIGTERM and throws if it needed SIGKILL, because V8 coverage is
lost then. `test/integration-standalone.test.js` still runs Node-RED in process.

Together they verify:

- `bullmq cmd` add/run behavior;
- manual `bullmq run` acknowledgement through `bullmq job`;
- native Job Scheduler creation, lookup, and removal;
- delayed-job commands;
- priority listing and counts;
- global rate-limit commands;
- every `msg.cmd` and `bullmq job` action, derived from their runtime switches;
- deduplication commands and `bullmq events` delivery;
- `bullmq flow` parent/child and bulk FlowProducer output;
- worker and producer recovery after Redis restarts;
- graceful Node-RED shutdown while a manual job is active;
- one-off delayed notification series and cron notification schedulers.

One test is explicitly Redis-only and says so in its name: the restart check, which stops the Redis container, starts a new one on the same host port, and waits on raw ioredis `ready` events. PostgreSQL has no raw client to observe.

## Playwright

Editor changes require Playwright coverage:

```sh
npm run test:playwright
```

Cover deployment field visibility, credential persistence, TLS fields, and edit dialogs for all node types.

## Docker Matrix

Use Docker for the topology matrix:

```sh
npm run test:deployments
```

The runner starts each fixture, waits for Redis or PostgreSQL readiness, runs
`test/integration-deployment.test.js`, and removes volumes between deployments.

Current executable fixtures:

- `single-noauth`: standalone Redis without auth or TLS
- `single-auth`: standalone Redis with ACL auth
- `single-tls`: standalone Redis with TLS
- `cluster-auth`: two-node Redis Cluster with ACL auth and BullMQ `{bull}` prefix coverage
- `cluster-tls`: two-node Redis Cluster with TLS and BullMQ `{bull}` prefix coverage
- `sentinel-auth`: Redis master, two replicas, and three Sentinels with data-node ACL auth
- `sentinel-tls`: Redis master, two replicas, and three TLS-enabled Sentinels
- `postgres-plain`: PostgreSQL without TLS
- `postgres-tls`: PostgreSQL with the Docker-only self-signed TLS fixture

The shared deployment test proves Node-RED load, credential-backed auth, add/run delivery, native scheduler creation/removal, absolute scheduler minute/second metadata, live cancellation retries and `cancelAllJobs`, and OpenTelemetry add/process spans plus completed/duration metrics. The Docker topology fixtures use local self-signed test certificates and disable certificate verification. The dedicated PostgreSQL TLS integration test verifies that certificate through the credential-backed CA field; MemoryDB covers verified TLS for Redis.

## AWS MemoryDB

MemoryDB tests are opt-in. Use environment variables only:

- `MEMORYDB_ENDPOINT`
- `MEMORYDB_PORT`
- `MEMORYDB_USERNAME`
- `MEMORYDB_PASSWORD`
- optional `MEMORYDB_TLS`
- explicit enable flag such as `MEMORYDB_ENABLED=1`

Run MemoryDB with the same deployment harness:

```sh
MEMORYDB_ENABLED=1 npm run test:deployments
```

Never write these values to repository files, examples, fixtures, snapshots, or logs.
