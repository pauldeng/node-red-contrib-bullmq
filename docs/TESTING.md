# Testing

## Test Tiers

There are three tiers.

| Command             | Runs                                                                                                                                                      | Time budget                          |
| ------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------ |
| `npm test`          | Unit and contract tests. No Docker, no browser.                                                                                                           | seconds                              |
| `npm run test:ci`   | `npm test`, the live Redis and PostgreSQL integration suites (without the Redis restart case), the Playwright `@smoke` tests, and coverage.               | the whole CI workflow stays <= 8 min |
| `npm run test:full` | Everything in ci, plus the Redis restart case, the two PostgreSQL suites, the full Playwright suite, the Docker topology matrix, and one combined report. | none                                 |

`npm run test:ci` and `npm run test:full` both call `scripts/run-tier.js`. CI runs `test:ci`. There are no scheduled CI jobs.

Run `npm run profile` before a release. It measures the CPU and allocation use of `bull-queue.js` and `lib/` on both backends. It prints the top items. It is local only and is not part of a tier.

The `test:ci` and `test:full` runners also check the manifest and the Playwright run directory:

- **Manifest.** `test/required-cases.json` lists the live test names that each tier must pass. A skipped case is a failure. A missing case is also a failure. If Docker is not available, the live tests skip and the tier fails. The runner checks the Docker matrix for each deployment.
- **Teardown.** If the Playwright run directory still exists after the run, the tier fails. The supervisor keeps the directory if it cannot remove a container.

The runner treats coverage report failures as warnings. `c8 report --all` prints a table for `bull-queue.js` and `lib/`. If it fails, the runner prints a warning. `scripts/check-editor-coverage.js` prints line coverage or `unavailable` for each editor script. If there is no report, it prints `editor coverage unavailable`. It exits with status 0 in all these cases. The coverage hooks in `test/playwright/editor.spec.js` log a failure and the test continues. There is no percentage threshold.

The full tier sets two flags. `BULLMQ_INTEGRATION_FULL=1` enables the Redis restart case. `BULLMQ_INTEGRATION_POSTGRES=1` enables the two PostgreSQL suites.

To add a live test to a tier, add its exact name to `test/required-cases.json`. To put an editor test in the ci subset, tag its title `@smoke`.

## Fast Local Tests

```sh
npm test
npm run format:check
npm run lint:md
```

`npm test` runs built-in `node:test` suites for these areas:

- package metadata
- the Redis descriptors
- command argument forwarding
- the editor help text
- registration
- resource shutdown
- async style
- telemetry wiring
- Docker fixture contracts
- docs and examples

Each unit test that stays has a comment with its reason. The reason is one of K1 to K5 of `GOAL.md` section 5:

- K1: the real dependency is not available locally.
- K2: the behavior cannot be forced live in a deterministic way.
- K3: a contract on repository files.
- K4: exact argument forwarding that a live store cannot show.
- K5: input rejection before any I/O, or the pure acknowledgement state machine.

If a live test can show a behavior, assert it live and delete its unit test. The lifecycle checks are in `test/shutdown.test.js`. The implementation constraints for a bounded close are in `test/async-style.test.js`. `npm run format:check` runs Prettier. `npm run lint:md` runs markdownlint-cli2 on every Markdown file (config: `.markdownlint-cli2.jsonc`). CI gates all three on every pull request.

## Node-RED Runtime Tests

Run real Node-RED flows in the runtime tests for:

- `bullmq cmd` success and failure paths
- `bullmq run` immediate and manual modes
- `bullmq job` acknowledgement actions
- `bullmq events`
- `bullmq flow`
- BullMQ v6 Job Scheduler commands

The local Redis and PostgreSQL integration suite is opt-in. Run it with:

```sh
npm run test:integration
```

It sets `BULLMQ_INTEGRATION=1`. If `BULLMQ_INTEGRATION_FULL=1` is not set, it skips the Redis restart case. It runs `test/integration-harness.test.js` and `test/integration-standalone.test.js`. Each backend-neutral flow runs against a temporary Redis container and a temporary PostgreSQL container. Redis runs only in the container, never from a local `redis-server`.

The images are pinned to exact releases on purpose (`redis:8.12.2-alpine`, `postgres:19.0-alpine`). The pins are in `test/helpers/stores.js` and the Docker deployment fixtures. To use a newer patch, make a deliberate change. If Docker is not available, the tests report a skip with the reason. They do not omit the tests silently.

Both files run Node-RED as a real child process (`test/helpers/node-red.js`). They observe it through the admin API and the editor `/comms` websocket. `stop()` sends SIGTERM. It throws if it needs SIGKILL, because SIGKILL loses the V8 coverage.

`test/integration-standalone.test.js` starts one store and one Node-RED child for each backend for the whole file. It deploys a fresh flow for each test. Only the Redis restart case has its own store and child.

Dynamic messages (a jobId, a `bull.ackId`, a `msg.cmd`) go in through `http in` nodes (`httpIn` in `test/helpers/flows.js`, `nr.send(id, msg)`). Results come back as debug records, status records, Catch nodes, or an inspector Queue.

A test that asserts on `bullmq events` output first adds probe jobs until the events node reports one. This is because `QueueEvents.waitUntilReady()` resolves before the stream read is live.

Together they verify:

- `bullmq cmd` add and run behavior
- manual `bullmq run` acknowledgement through `bullmq job`
- native Job Scheduler creation, lookup, and removal
- delayed-job commands
- priority listing and counts
- global rate-limit commands
- every `msg.cmd` and `bullmq job` action, derived from their runtime switches
- deduplication commands and `bullmq events` delivery
- `bullmq flow` parent and child jobs, and bulk FlowProducer output
- worker and producer recovery after Redis restarts
- an active manual job that a redeploy leaves in the `failed` state when it closes the worker node
- one-off delayed notification series and cron notification schedulers
- a rejected config node (each normalization error with its log diagnostic, and the dependent `bullmq cmd` that shows `missing queue`), the blank or stale settings that must keep working, and a Redis producer that rejects a command while Redis is unreachable
- every rejected `bullmq cmd` input (the message, with nothing changed in the store) and a `Date` bound built in a Function node

The two PostgreSQL suites (`BULLMQ_INTEGRATION_POSTGRES=1`, in the full tier) use the same harness and the shared helpers in `test/helpers/live.js`. `test/integration-postgres.test.js` runs one PostgreSQL container and one Node-RED child, with a fresh database for each test. A direct `pg` query reads the schema and migration state.

`test/integration-postgres-tls.test.js` does the same against the TLS fixture image. Its TLS cases share one database. It passes the password and CA in the deploy body.

One test is an exception: "close lets a worker mid-job finish against a healthy database". It calls `releaseResource` on the worker directly. This is because, if Node-RED closes `bullmq run`, it first fails the active manual job. Therefore the test runs the nodes in process (the helper-free pattern of `test/shutdown.test.js`) against its own PostgreSQL container. This container is separate from the shared container of the file.

One test is explicitly Redis-only and says so in its name. It belongs to the full tier. It skips unless `BULLMQ_INTEGRATION_FULL=1` is set. It is the restart check. It stops the Redis container and starts a new one on the same host port. It waits for the `bullmq cmd` status to go red and then green. Then it expects `bullmq run` to process a job that was added after the restart. Docker assigns the port of the PostgreSQL container, so the same proof does not apply to PostgreSQL.

## Playwright

Editor changes need Playwright coverage. Run:

```sh
npm run test:playwright
```

`npm run test:playwright` runs the whole suite. `npx playwright test --grep @smoke` runs the ci subset. The subset tests the definition load, a config dialog, and one toggle. Only `editor.spec.js` records editor coverage. It uses `reportAnonymousScripts: true` to include the scripts that Node-RED injects. If a coverage hook fails, it prints a warning and the test continues.

Cover deployment field visibility, credential persistence, TLS fields, and edit dialogs for all node types. `test/playwright/editor.spec.js` also asserts these items:

- the registered node types and their defaults
- the keep-count, pool-max and worker validation (the validity of imported nodes)
- the numeric input bounds
- the job actions

`test/playwright/start-node-red.js` (the `webServer`) starts a real Redis container and a real PostgreSQL container, then Node-RED. On SIGTERM it removes them in reverse order. `playwright.config.js` gives the run directory and the port file to the workers through the environment.

The per-run PostgreSQL password is never in an environment variable or an argument. The supervisor writes it to `postgres.env` (mode 0600). The supervisor creates it with the `wx` flag inside the run directory that it created. Docker reads it with `--env-file`. The workers read the same file. The supervisor removes it with the directory.

If the supervisor cannot remove a container, it reports the container by name, fails the run, and keeps the directory. Playwright discards the exit code of the supervisor. Therefore only `npm run test:ci` and `test:full` check for that leftover directory. `npm run test:playwright` does not check for it. Trace, video and screenshot are `off`, because the test types the password into the config dialog.

Visual inspection is a local step. Never run it in CI. If `UI_SCREENSHOT_DIR` is set, `ui.spec.js` writes a masked screenshot at each key step. `ui-shots.spec.js` captures every node dialog and help at three window sizes.

Run `git diff --stat $(git merge-base origin/master HEAD)`. Take screenshots if the diff shows changes to `bull-queue.html`, `test/playwright/`, `playwright.config.js` or `icons/`. Also take screenshots if `package-lock.json` shows a new version of `node-red` or `@playwright/test`. Set `UI_SCREENSHOT_DIR` to a new directory outside the repository. Run `npm run test:playwright`. Examine the screenshots. If the screenshot run needs the teardown check, run the full tier (`npm run test:full`) with `UI_SCREENSHOT_DIR` set.

The browser suite works on Linux and macOS only. On Windows, Playwright force-kills its web server, so the containers are not removed.

`test/playwright/ui.spec.js` operates the editor on both backends and confirms each result in the store. It covers these actions:

- palette drag and mouse wiring
- the Import dialog
- the config node dialog
- Deploy
- the Inject button
- the debug sidebar
- node status

Every test resets the deployed flows first, uses its own queue name, and waits only on locators and `expect`. `scripts/run-tier.js` reads the Playwright JSON report. It requires every browser case named in `test/required-cases.json` (`@smoke` cases in `test:ci`, all in `test:full`). A missing or skipped case fails the tier.

## Proxy Settings

Run the live test tiers with loopback addresses (`127.0.0.1`, `localhost`) in `NO_PROXY`. This is a known limit. If `NODE_USE_ENV_PROXY=1` and `HTTP_PROXY` are set, the loopback `fetch` and WebSocket of the harness can go through the proxy. The requests carry test credentials, so a proxy can receive them. Example:

```sh
NO_PROXY=127.0.0.1,localhost npm run test:ci
```

## Docker Matrix

Use Docker for the topology matrix:

```sh
npm run test:deployments
```

The runner starts each fixture and waits until Redis or PostgreSQL is ready. It runs `test/integration-deployment.test.js`. It removes volumes between deployments.

These are the executable fixtures:

- `single-noauth`: standalone Redis without auth or TLS
- `single-auth`: standalone Redis with ACL auth
- `single-tls`: standalone Redis with TLS
- `cluster-auth`: two-node Redis Cluster with ACL auth and BullMQ `{bull}` prefix coverage
- `cluster-tls`: two-node Redis Cluster with TLS and BullMQ `{bull}` prefix coverage
- `sentinel-auth`: Redis master, two replicas, and three Sentinels with data-node ACL auth
- `sentinel-tls`: Redis master, two replicas, and three TLS-enabled Sentinels. One Sentinel also listens without TLS on port 26396. A required case connects through it with data TLS on.
- `postgres-plain`: PostgreSQL without TLS
- `postgres-tls`: PostgreSQL with the Docker-only self-signed TLS fixture

The shared deployment test runs Node-RED as a real child process (one for each deployment). It preloads `test/helpers/otel-recorder.js`. The recorder registers tracer and meter providers in the child. It reports each span and metric point as an `otel:` stdout line, which the test reads as log records. The test proves these items:

- Node-RED load
- credential-backed auth
- add and run delivery
- native scheduler creation and removal
- absolute scheduler minute and second metadata
- live cancellation retries and `cancelAllJobs`
- OpenTelemetry add and process spans, and completed and duration metrics

The Docker topology fixtures use local self-signed test certificates and disable certificate verification. The dedicated PostgreSQL TLS integration test verifies that certificate through the credential-backed CA field. MemoryDB covers verified TLS for Redis.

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
