# Reference Map

## Runtime

- `bull-queue.js`: Node-RED registration and runtime glue.
- `lib/connections.js`: backend selection, Redis deployment normalization and ioredis descriptors, and PostgreSQL pool configuration.
- `lib/scheduler.js`: BullMQ v6 Job Scheduler id handling and serialization.
- `lib/commands.js`: `bullmq cmd` dispatch.
- `lib/serialization.js`: message-safe BullMQ serialization.
- `lib/acknowledgements.js`: manual-acknowledgement registry for `bullmq run`/`bullmq job`. Each entry removes itself when it settles.

## Editor

- `bull-queue.html`: Node-RED edit dialogs and help text.
- `icons/bull_icon.png`: palette icon.

## Tests

- `test/package-contract.test.js`: dependency and runtime import contract.
- `test/connections.test.js`: the Redis descriptors and PostgreSQL defaults that no local store can show (K1, K4). Live tests in `test/integration-standalone.test.js` cover config rejection, tolerated settings and the fail-fast producer.
- `test/commands.test.js`: narrow checks of argument forwarding and call order (K2, K4). Live tests in `test/integration-standalone.test.js` cover every rejected `msg.cmd` input and every reply shape.
- `test/acknowledgements.test.js`: lifecycle of the manual-acknowledgement registry and prevention of leaks.
- `test/shutdown.test.js`: BullMQ and ioredis resource ownership, cleanup after a partial redeploy, and concurrent shutdown.
- `test/async-style.test.js`: constraints on the async implementation of the bounded close.
- `test/node-red-registration.test.js`: Node-RED node type registration. It also tests the status, latch and construction-failure cases that a live store cannot force.
- `test/editor-contract.test.js`: the help text of the six nodes (K3). Playwright tests in `test/playwright/editor.spec.js` cover field behavior, defaults and validation.
- `test/docs-contract.test.js`: required docs and examples.
- `test/telemetry.test.js`: opt-in telemetry wiring. It includes the QueueEvents exclusion.
- `test/docker-matrix-contract.test.js`: Docker deployment fixture and runner contract.
- `test/redis-characterization.test.js`: pins the Redis descriptors and BullMQ options to prevent drift of the backend seam.
- `test/postgres-wiring.test.js`: two wiring checks that a store cannot show reliably. First, no `prefix` reaches BullMQ on the PostgreSQL path. Second, that path never creates a Redis connection. Live tests cover connection ownership (`integration-standalone.test.js`) and the configured schema (`integration-postgres.test.js`).
- `test/integration-postgres.test.js`: opt-in tests of PostgreSQL migrations, custom schema, and close behavior. They use one container and the real Node-RED child-process harness (one database for each test). Only the mid-job close test runs the nodes in process, in its own container, because it must skip the close handler of `bullmq run`.
- `test/integration-postgres-tls.test.js`: opt-in tests of a verified-TLS round trip and of the failure when the CA is absent. They use the real Node-RED child-process harness (both cases share one database). The test also has the always-on SNI check of `ssl.servername`.
- `test/helpers/live.js`: shared fixture, `liveTest` queue, and `through`, `request` and `collect` helpers for the live suites.
- `test/integration-standalone.test.js`: opt-in local Redis and PostgreSQL flows on the real Node-RED child-process harness (one child for each backend). It has standing coverage of commands and actions, schedulers, delayed jobs, events, and flow producer jobs.
- `test/integration-deployment.test.js`: opt-in test of an external Redis or PostgreSQL deployment flow. Docker and MemoryDB use it. It runs on the real Node-RED child-process harness with the telemetry recorder preloaded.
- `test/helpers/otel-recorder.js`: `--require` preload for a Node-RED child. It registers tracer and meter providers that record data. It writes each span and metric point as an `otel:` stdout line.
- `test/flow-defaults.test.js`: the `bullmq flow` retention defaults. The code makes one copy for each queue, and values that the caller sets take priority.
- `test/integration-harness.test.js`: opt-in tracer on the real Node-RED child-process harness. It covers the manual acknowledgement flow on both backends.
- `test/helpers/stores.js`: local Redis and PostgreSQL integration fixtures and backend adapters.
- `test/helpers/node-red.js`: starts a real Node-RED child process. It deploys flows through the admin API. It records debug, status and deploy events from `/comms`, and logs from the stdout and stderr of the child.
- `test/helpers/flows.js`: flow builders (`flow`, `debug`, `inject`, `httpIn`, `catchNode`, `complete`, `check`) for that harness.
- `test/playwright/editor.spec.js`: editor dialog behavior in a real Node-RED browser session. Tests with the `@smoke` tag form the ci subset. Every test also writes raw V8 editor coverage to `coverage/editor-raw`.
- `test/editor-coverage-check.test.js`: proves that the editor coverage check fails when collection is off.
- `test/UNIT_TEST_INVENTORY.md`: every unit test that was deleted (with its replacing end-to-end test and mutation group) or kept (with its K1 to K5 reason).
- `test/required-cases.json`: the live test names that must pass in each tier. A skipped or absent case fails the tier.

## Deployment Test Fixtures

- `scripts/run-tier.js`: the `test:ci` and `test:full` tier runner. It has the stages, the runtime coverage with c8, and the manifest check.
- `scripts/check-editor-coverage.js`: reports coverage of the six script bodies in `bull-queue.html`. It fails if the report or a body is absent.
- `scripts/profile.js`: local CPU and memory profile of a real Node-RED flow on Redis and PostgreSQL (`npm run profile`). CI does not run it.
- `scripts/complexity-inventory.js`: lists every shipped function. `--check` fails when `docs/COMPLEXITY.md` has an absent or extra row.
- `docs/COMPLEXITY.md`: time and space cost of every shipped function, with the decisions for the first candidates.
- `scripts/run-deployment-tests.js`: Docker and optional MemoryDB deployment runner. If `BULLMQ_DEPLOYMENT_RESULTS` is set, it writes the results of each deployment to that location.
- `test/deployments/single-noauth/`: standalone Redis without auth.
- `test/deployments/single-auth/`: standalone Redis with ACL auth.
- `test/deployments/single-tls/`: standalone Redis with TLS.
- `test/deployments/cluster-auth/`: Redis Cluster with ACL auth.
- `test/deployments/cluster-tls/`: Redis Cluster with TLS.
- `test/deployments/sentinel-auth/`: Redis Sentinel with data-node ACL auth.
- `test/deployments/sentinel-tls/`: Redis Sentinel with TLS for data-node and Sentinel connections.
- `test/deployments/postgres-plain/`: PostgreSQL without TLS.
- `test/deployments/postgres-tls/`: PostgreSQL with TLS.
- `test/deployments/tls-certs/`: local self-signed certificates for Docker TLS fixtures.

## Agent Docs

- `AGENTS.md`: entry point. `CLAUDE.md` imports it.
- `docs/RULES.md`: hard constraints.
- `docs/CHANGE_WORKFLOW.md`: change procedure.

## User Docs

- `README.md`: overview and installation.
- `docs/NODE_GUIDE.md`: node behavior.
- `docs/COMMANDS.md`: command reference.
- `docs/CONNECTIONS.md`: Redis and PostgreSQL backends.
- `docs/TELEMETRY.md`: opt-in OpenTelemetry tracing and metrics.
- `docs/MIGRATION.md`: breaking upgrade from older package versions.
- `docs/TESTING.md`: verification plan.
- `docs/TROUBLESHOOTING.md`: operational issues.
