# Testing

## Test Tiers

There are three tiers.

| Command             | Runs                                                                                                                                                      | Time budget                          |
| ------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------ |
| `npm test`          | Unit and contract tests. No Docker, no browser.                                                                                                           | seconds                              |
| `npm run test:ci`   | `npm test`, the live Redis and PostgreSQL integration suites (without the Redis restart case), the Playwright `@smoke` tests, and coverage.               | the whole CI workflow stays <= 8 min |
| `npm run test:full` | Everything in ci, plus the Redis restart case, the two PostgreSQL suites, the full Playwright suite, the Docker topology matrix, and one combined report. | none                                 |

`npm run test:ci` and `npm run test:full` both call `scripts/run-tier.js`. CI runs `test:ci`. There are no scheduled CI jobs.

Run `npm run profile` before a release. It profiles `bull-queue.js` and `lib/` on both backends and prints the top CPU and allocation items. It is local only and is not part of a tier.

A tier fails in three cases besides a failing test:

- **Manifest.** `test/required-cases.json` lists the live test names each tier must pass. A skipped case is a failure, and so is a missing case. This is how "Docker is not available" fails a tier: the live tests would skip. The Docker matrix is checked per deployment.
- **Runtime coverage contributors.** Each stage runs with `NODE_V8_COVERAGE` pointing at one fresh directory. After a stage, at least one new file there must mention `bull-queue.js`. A stage that ran without coverage fails the tier.
- **Editor coverage.** `scripts/check-editor-coverage.js` must find the report and all six `<script type="text/javascript">` bodies of `bull-queue.html` in it. `test/editor-coverage-check.test.js` proves that it fails when collection is off.

Coverage is reported, not gated. `c8 report --all` prints a table for `bull-queue.js` and `lib/`, and the editor check prints line coverage per script. There is no percentage threshold.

Flags that the full tier sets: `BULLMQ_INTEGRATION_FULL=1` enables the Redis restart case, and `BULLMQ_INTEGRATION_POSTGRES=1` enables the two PostgreSQL suites.

Add a live test to a tier by adding its exact name to `test/required-cases.json`. Tag an editor test `@smoke` in its title to put it in the ci subset.

## Fast Local Tests

```sh
npm test
npm run format:check
npm run lint:md
```

`npm test` runs built-in `node:test` suites for package metadata, the Redis descriptors, command argument forwarding, the editor help text, registration, resource shutdown, async style, telemetry wiring, Docker fixture contracts, docs, and examples. Each unit test that stays carries a comment with its reason, one of K1 to K5 of `GOAL.md` section 5: K1 the real dependency is not available locally, K2 the behavior cannot be forced live deterministically, K3 a contract on repository files, K4 exact argument forwarding a live store cannot show, K5 input rejection before any I/O or the pure acknowledgement state machine. A behavior that a live test can show is asserted live, and its unit test is deleted. The lifecycle checks live in `test/shutdown.test.js`; bounded-close implementation constraints live in `test/async-style.test.js`. `npm run format:check` runs Prettier, and `npm run lint:md` runs markdownlint-cli2 on every Markdown file (config: `.markdownlint-cli2.jsonc`). CI gates all three on every pull request.

## Node-RED Runtime Tests

Runtime coverage should run actual Node-RED flows for:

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

It sets `BULLMQ_INTEGRATION=1` and, without `BULLMQ_INTEGRATION_FULL=1`, skips the Redis restart case. It runs `test/integration-harness.test.js` and
`test/integration-standalone.test.js`. Each backend-neutral flow runs against a
temporary Redis container and a
temporary PostgreSQL container; Redis runs only in the container, never from a
local `redis-server`. The images are pinned to exact releases on purpose
(`redis:8.12.2-alpine`, `postgres:19.0-alpine`), in `test/helpers/stores.js`
and the Docker deployment fixtures; a newer patch is a deliberate change. When
Docker is not available, its tests are reported as skipped with the reason
rather than silently omitted.

Both files run Node-RED as a real child process (`test/helpers/node-red.js`),
observed through the admin API and the editor `/comms` websocket. `stop()` sends
SIGTERM and throws if it needed SIGKILL, because V8 coverage is lost then.
`test/integration-standalone.test.js` starts one store and one Node-RED child per
backend for the whole file and deploys a fresh flow per test; only the Redis
restart case has its own store and child. Dynamic messages (a jobId, a
`bull.ackId`, a `msg.cmd`) go in through `http in` nodes (`httpIn` in
`test/helpers/flows.js`, `nr.send(id, msg)`); results come back as debug records,
status records, Catch nodes, or an inspector Queue. A test that asserts on
`bullmq events` output first adds probe jobs until the events node reports one,
because `QueueEvents.waitUntilReady()` resolves before the stream read is live.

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
- an active manual job is finalized as failed when a redeploy closes its worker node;
- one-off delayed notification series and cron notification schedulers.
- a rejected config node (each normalization error, by its log diagnostic, with the dependent `bullmq cmd` showing `missing queue`), the blank or stale settings that must keep working, and a Redis producer that rejects a command while Redis is unreachable;
- every rejected `bullmq cmd` input (the message, with nothing changed in the store) and a `Date` bound built in a Function node.

The two PostgreSQL suites (`BULLMQ_INTEGRATION_POSTGRES=1`, in the full tier) use the same
harness and the shared helpers in `test/helpers/live.js`. `test/integration-postgres.test.js`
runs one PostgreSQL container and one Node-RED child, with a fresh database per test; schema
and migration state are read with a direct `pg` query. `test/integration-postgres-tls.test.js`
does the same against the TLS fixture image (its TLS cases share one database), passing the password and CA in the deploy body.
The one exception is "close lets a worker mid-job finish against a healthy database": it
calls `releaseResource` on the worker directly, because closing `bullmq run` through Node-RED
first fails the active manual job. It therefore runs the nodes in process (the helper-free
pattern of `test/shutdown.test.js`) against its own PostgreSQL container, separate from the file's shared one.

One test is explicitly Redis-only and says so in its name. It belongs to the full tier and skips unless `BULLMQ_INTEGRATION_FULL=1`. It is the restart check: it stops the Redis container, starts a new one on the same host port, waits for the `bullmq cmd` status to go red and green again, and then expects `bullmq run` to process a job added after the restart. PostgreSQL's container has a Docker-assigned port, so the same proof does not parameterize.

## Playwright

Editor changes require Playwright coverage:

```sh
npm run test:playwright
```

`npm run test:playwright` runs the whole suite. `npx playwright test --grep @smoke` runs the ci subset: definitions load, a config dialog, and one toggle. Each test records Chromium JS coverage with `reportAnonymousScripts: true`, because Node-RED injects the editor scripts dynamically.

Cover deployment field visibility, credential persistence, TLS fields, and edit dialogs for all node types. `test/playwright/editor.spec.js` also asserts the registered node types and their defaults, the keep-count, pool-max and worker validation (the validity of imported nodes), the numeric input bounds, and the job actions.

`test/playwright/start-node-red.js` (the `webServer`) starts a real Redis and a real PostgreSQL container, then Node-RED, and removes them in reverse order on SIGTERM. `playwright.config.js` hands the run directory and the port file to the workers through the environment. The per-run PostgreSQL password is never in an environment or argument: the supervisor writes it to `postgres.env` (mode 0600, created with `wx`) inside the run directory it created, Docker reads it with `--env-file`, the workers read the same file, and it is removed with the directory. A container that cannot be removed is reported by name, fails the run and keeps the directory; Playwright discards the supervisor's exit code, so only `npm run test:ci`, `test:full` and `ui-inspect --run` check for that leftover directory (`npm run test:playwright` does not). Trace, video and screenshot stay `off`, because the password is typed into the config dialog.

Visual inspection is a local step, never run in CI. With `UI_SCREENSHOT_DIR` set, `ui.spec.js` writes a masked screenshot at each key step and `ui-shots.spec.js` captures every node dialog and help at three window sizes. `node scripts/ui-inspect.js` lists the UIs whose hash (the node's template, script and help plus `ui-shots.spec.js`, or the test source) differs from `.ui-inspected.json` (git-ignored); `--run` takes the screenshots for those only, into a new `shots-*` directory under `UI_SCREENSHOT_DIR` (it deletes nothing), `--record <reviewer>` records them as inspected. `test:full` runs the list mode and never fails on it. The browser suite is supported on Linux and macOS only: on Windows, Playwright force-kills its web server, so the containers are not removed.

`test/playwright/ui.spec.js` drives the editor on both backends (palette drag and mouse wiring, the Import dialog, the config node dialog, Deploy, the Inject button, the debug sidebar, node status) and confirms each result in the store. Every test resets the deployed flows first, uses its own queue name, and waits only on locators and `expect`. `scripts/run-tier.js` reads the Playwright JSON report and requires every browser case named in `test/required-cases.json` (`@smoke` cases in `test:ci`, all in `test:full`): a missing or skipped case fails the tier.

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

The shared deployment test runs Node-RED as a real child process (one per deployment) with `test/helpers/otel-recorder.js` preloaded: the recorder registers tracer and meter providers in the child and reports each span and metric point as an `otel:` stdout line, which the test reads as log records. It proves Node-RED load, credential-backed auth, add/run delivery, native scheduler creation/removal, absolute scheduler minute/second metadata, live cancellation retries and `cancelAllJobs`, and OpenTelemetry add/process spans plus completed/duration metrics. The Docker topology fixtures use local self-signed test certificates and disable certificate verification. The dedicated PostgreSQL TLS integration test verifies that certificate through the credential-backed CA field; MemoryDB covers verified TLS for Redis.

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
