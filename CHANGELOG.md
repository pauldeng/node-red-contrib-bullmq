# Changelog

All notable changes to this package are documented here.

## 3.0.2 - 2026-12-28

Dependencies:

- Upgraded BullMQ to 6.9.3 (from 6.7.15), pinned exactly. No change to the nodes, messages or settings. No new PostgreSQL migrations. BullMQ fixes in this range:
  - A Worker keeps renewing the lock of a job that runs again when an earlier run of the same job finishes (6.8.0).
  - A Worker never sends a `BZPOPMIN` timeout below 0.002 s. Some Redis servers, such as AWS ElastiCache, block forever on 0.001 s (6.9.2).
  - With **Telemetry** metrics on, producers record a new `bullmq.jobs.added` counter (6.9.0).
- Development tools: Node-RED 5.0.12, Playwright 1.66.1, Prettier 3.10.3, markdownlint-cli2 0.25.0, bullmq-otel 2.0.2.

## 3.0.1 - 2026-12-18

Security (GHSA-9q2r-wgp9-54fp):

- Fixed Redis Sentinel with **TLS** on and **Sentinel TLS** off: the connection to the master did not use TLS, so the password and job data went in plaintext. The two switches are now independent: **TLS** encrypts the data connection, **Sentinel TLS** encrypts discovery.
- Fixed a TLS setting with spaces, for example `"true "` from an imported flow or an environment variable: the runtime turned **Verify TLS** off. The runtime and the editor now ignore the spaces. This also applies to the other on/off settings: **Migrations**, **Telemetry** and its metrics.
- Fixed Redis endpoint errors: they included the endpoint text, which can hold a password. They now name only the problem.

Fixes:

- Manual acknowledgement: while `moveToWait`, `moveToDelayed` or `rateLimit` waits for the backend, another action on the same acknowledgement now fails. Before, both could report success. If the worker loses the job lock, the acknowledgement now fails, and later actions on it fail too.
- PostgreSQL: `bullmq cmd` and `bullmq flow` now recover by themselves when the database starts after the deploy. Before, they failed until a full deploy.
- The runtime now rejects these settings at deploy, with an error:
  - A Redis **Database** that is not a whole number of 0 or more, on standalone and Sentinel connections. Before, a value that is not a number used database 0, and a negative or fractional value went to Redis.
  - A manual **Ack Timeout** above 2147483647 ms. Before, the job failed after 1 ms. The editor marks this limit too.
  - A Cluster **Prefix** whose first hash tag is empty, such as `{}{bull}`.
- A queue name that BullMQ rejects, such as `bad:name`, no longer leaves a Redis connection open on each deploy.
- Job data `false`, `0` and `""` now reach `bullmq run` unchanged. On Redis, `null` does too. Before, they arrived as `{}`. PostgreSQL still stores `null` as `{}`.
- Job ids and scheduler ids are now used exactly, spaces included. Before, `" abc "` was trimmed, so `removeJob` could remove a different job. Commands that require an id still reject an id of only spaces.
- The `drained` event now has its event id in `msg.bull.eventId` and no payload. Before, the id was in `msg.payload`.
- A connection whose graceful close fails, for example a Redis `QUIT` that the server renamed, is now disconnected at close. Before, its socket stayed open.

Dependencies:

- Upgraded BullMQ to 6.7.15 (from 6.7.14), pinned exactly. On Redis, a global rate limit's duration now takes precedence over the Limiter Duration of a `bullmq run` node. PostgreSQL is unchanged. No new PostgreSQL migrations. Leave the Limiter fields blank when you use a global rate limit.

## 3.0.0 - 2026-12-14

- Breaking: the Node.js floor is now 24 (`engines.node` is `>=24`). Node.js 22 is no longer supported. CI tests Node.js 24.0.0 and 26.x.
- Breaking: `pg` is now a dependency, pinned exactly to 8.23.1, and is installed with this package. It is no longer an optional peer dependency. A separately installed `pg` can be removed. `bullmq-otel` stays an optional peer dependency. The node no longer has a separate "pg is not installed" failure category. If BullMQ cannot load the driver (for example, `NODE_PG_FORCE_NATIVE` is set and `pg-native` is not installed), the node reports BullMQ's own error; see docs/TROUBLESHOOTING.md.
- Breaking: upgraded to ioredis 6.2.0 (from 5.11.1), pinned exactly. ioredis 6 uses RESP3 by default; the package does not set `protocol`. Redis 5 falls back to RESP2. ioredis 6 also changes the defaults `keepAlive` (0 to 30000 ms) and `maintNotifications` (now `"auto"` on standalone and Sentinel connections; ioredis 6.2.0 disables it on Cluster data connections), and Sentinel connections now also use RESP3. See docs/CONNECTIONS.md.
- Breaking: upgraded to BullMQ 6.7.14 (from 6.3.1), pinned exactly. The shutdown workarounds for an unreachable Redis were re-checked against the 6.7.14 source and still apply.
- Breaking: on PostgreSQL with **Migrations** off, apply the BullMQ migrations `0003_dedup_stale_key` to `0013_get_range_ascending` before you upgrade. BullMQ 6.7.14 accepts the older schema without an error, but it lacks the newer SQL. Migration 0005 fixes the release order of a `bullmq flow` parent, 0006 adds `deduplication.reschedule`, and 0013 fixes `getJobs` for ascending ranges of waiting or active jobs. Without 0013, `getJobs` can select incorrect jobs for those ranges (the same in 2.0.0). Run the migration with BullMQ 6.7.14 (install 3.0.0 or a separate BullMQ 6.7.14 first), and make sure that the migration record reaches `0013`. Turning **Migrations** on is the simplest way. See docs/MIGRATION.md and docs/CONNECTIONS.md.
- Breaking: the old Bull v4 command names (`count`, `getRepeatableJobs`, `getRepeatableJobByKey`, `removeRepeatableByKey`) now fail with the generic `Unsupported bullmq cmd` error. The error no longer names the replacement command; see docs/MIGRATION.md.
- On PostgreSQL, `getJobCounts` on a paused queue now counts a waiting job as `waiting`, like Redis. BullMQ 6.3.1 reported it as 0. This comes from the BullMQ upgrade.
- Added the `getDelayedCount` command. It counts the delayed jobs and replies with a number in `msg.payload`. With `msg.timestamp` (epoch milliseconds or a `Date`), it counts only the delayed jobs due strictly before that time. With no `msg.timestamp`, or `null`, it counts all delayed jobs. The command rejects any other value. It is a new command, so no flow changes.
- Documented the deduplication job options `ttl`, `extend`, `replace` and `reschedule` (BullMQ 6.6.0), with a debounce example, in the `bullmq cmd` help, `docs/COMMANDS.md` and `docs/NODE_GUIDE.md`. `reschedule` acts only while the existing job is delayed, and `replace: true` overrides it. A live test on Redis and PostgreSQL covers `deduplication.reschedule`.
- Added a warning for an old PostgreSQL schema. With **Migrations** off, each time a BullMQ connection starts (deploy, redeploy, restart) and the migration record can be read, a schema older than the migrations BullMQ ships is reported with `node.warn()` in the Debug sidebar and the Node-RED log. It names the schema, the latest applied and latest shipped migration, the effect of the missing migrations 0005, 0006 and 0013, and how to migrate. The queue runs, and Catch nodes do not trigger. It does not repeat when the pool reconnects.
- Added tabs to the editor dialogs. The queue config dialog has Connection, Security and Advanced tabs. The `bullmq run` dialog has General and Advanced tabs. A red dot on a tab label shows a field that Node-RED marked invalid. Saved properties, defaults and validators are unchanged.
- Added explanations, examples and links to the BullMQ guides in the node help and docs for hard options: cron patterns, retries and backoff, priority, `clean`, concurrency and rate limits, manual acknowledgement, flow failure options, Cluster hash tags, job retention and telemetry.
- Added a debounce step with `deduplication.reschedule`, and `getDelayedCount` steps with and without `msg.timestamp`, to `examples/delayed_jobs.json`. Added a Job Scheduler lifecycle example.
- The acknowledgement id of `bullmq run` is now a random UUID (`crypto.randomUUID()`). A `bullmq job` node needs only this id to settle the job, and the old id was partly guessable.
- Flow job defaults: `bullmq flow` copies the retention defaults once for each queue, not once for each job. The output is unchanged, and values that the caller sets still win.
- Added `npm run profile` (`scripts/profile.js`, local only), which ranks the CPU and allocation hot spots of this package on Redis and PostgreSQL. The measured complexity decisions are in `docs/ARCHITECTURE.md`.
- Fixed the editor so that a config node saved without `tlsRejectUnauthorized`, or with `null` or an empty value, shows **Verify TLS** on, as the runtime verifies. Before, renaming the queue and deploying silently turned certificate verification off.
- Fixed documentation errors that predate this release: `bullmq flow` does not fill in a queue name; the Redis Cluster hash-tag rule covers every effective prefix in a flow tree; `setGlobalRateLimit` reads `max` and `duration` from `msg` or `msg.payload`; `cancelAllJobs` cancels every active job on the worker; a ready raw Redis client force-disconnects only when `quit()` does not settle, and a client that is not ready disconnects at once; an unacknowledged job fails its attempt and runs again only with attempts left.
- Documented that `bullmq events` on PostgreSQL can skip events when many jobs finish at the same time, and the three producer command limits kept from 2.0.0 (see docs/TROUBLESHOOTING.md). Added a Performance Tips section to docs/NODE_GUIDE.md.
- Development: Playwright 1.66.0, node-red 5.0.10, prettier 3.10.2. Added live Playwright suites for the editor on Redis and PostgreSQL, and replaced in-process unit tests with live tests.

## 2.0.0 - 2026-08-26

- Upgraded to BullMQ 6.3.1 (from 5.80.9); ioredis stays pinned at 5.11.1. Persisted BullMQ v5 repeatable-job data is not migrated to v6 -- remove it before upgrading. See docs/MIGRATION.md.
- Added a PostgreSQL backend. `bullmq-queue-server` gains a `backend` selector; `postgres` replaces the Redis topology, key prefix, and database-number fields with `database`, `schema`, `max` (pool size), and `migrate`. The `backend` property is optional and its absence means Redis, in the runtime and in the editor alike, so config-node JSON written without the field loads and reopens as a Redis queue rather than as an unset one. See docs/CONNECTIONS.md.
- `pg` is declared as an optional peer dependency and is not installed with this package. Install it separately (`npm install pg`) before selecting the backend; a missing install is reported once per config node on first use, naming the command, rather than at load.
- PostgreSQL migrations run on connect by default, creating and updating BullMQ's schema under a PostgreSQL advisory lock so concurrent queue, worker, and event starts converge on one migration. With migrations off, a missing or outdated schema is reported as an actionable error and the node stays usable.
- TLS serves both backends. On PostgreSQL, node-postgres derives the TLS server name from the connection host, so the server-name override applies only when the host is a literal IP address.
- PostgreSQL limitations, recorded rather than worked around: no Cluster or Sentinel, no key prefix, event rows are never trimmed because BullMQ's adapter ignores `maxEvents`, and three adapter operations are unimplemented upstream (`trimEvents`, `removeDeprecatedPriorityKey`, and `paginate` outside a flow's dependency keys). None is on a path these nodes use.
- Raised the runtime floor to Node.js 22.9+ and Node-RED 5.x, dropping Node.js 18/20 and Node-RED 4.1.x support.
- Breaking: replaced all `bull*` node type names with `bullmq*` names; old flow types are not registered.
- Breaking: removed `msg.command`, `msg.jobid`, plaintext credential fallbacks, and the `memorydb` deployment alias.
- Breaking: removed repeatable-job command aliases and `add` repeat options. Use BullMQ v6 Job Scheduler commands with `msg.schedulerId`, `msg.repeat.pattern`, optional `msg.repeat.tz`, and `msg.template`.
- Breaking: the `paused` job state is gone from BullMQ -- `getJobState` now reports `waiting` for a paused-queue job and `getJobCounts` no longer has a `paused` key. Use the new `isPaused` command to check the queue itself.
- Breaking: `bullmq flow` child jobs without an explicit `opts.jobId` now get UUIDs instead of incremental numeric ids.
- Breaking: the default `bullmq events` filter now includes `retries-exhausted`. A flow using an empty event filter starts receiving this additional event type.
- Added BullMQ v6 cooperative job cancellation: `bullmq job` gains `cancelJob` and `cancelAllJobs`, acknowledgement-scoped like every other `bullmq job` action.
- Added `isPaused`, `isMaxed`, and `getVersion` to `bullmq cmd`.
- Added opt-in OpenTelemetry tracing and metrics for `Queue`, `Worker`, and `FlowProducer` (`telemetry`, `telemetryServiceName`, `telemetryMetrics` on `bullmq-queue-server`), off by default. See docs/TELEMETRY.md.
- Rejected `addBulk` entries that carry repeat options, pointing at the Job Scheduler commands instead.
- Added a `postgres_backend.json` example, and a `scheduled_notifications.json` example covering a delayed notification series built from ISO-8601 instants plus a cron Job Scheduler that carries its message in the template.
- The integration suite runs its backend-neutral flows against both Redis and PostgreSQL, with standing live coverage for every `msg.cmd` and every `bullmq job` action, and the Docker matrix gains `postgres-plain` and `postgres-tls` fixtures.
- Updated development dependencies: @playwright/test 1.66.0, node-red 5.0.10, pg 8.23.1, prettier 3.10.2.

## 1.0.3 - 2026-07-20

- Updated to BullMQ 5.80.9 and ioredis 5.11.1, both pinned exactly.
- Paired every BullMQ resource with its owned ioredis connection, closed runtime resources on redeploy, and made independent config-node shutdowns concurrent.
- Added unambiguous Cluster and Sentinel endpoint parsing for IPv6 and Redis URLs; URL credentials are rejected in favor of Node-RED credential fields, and explicit schemes must match TLS settings.
- Required Worker concurrency and limiter values to be positive integers, with limiter maximum and duration configured together in both the runtime and editor.
- Hid deployment- and completion-specific editor fields when they do not apply, and corrected the downstream manual-acknowledgement example.

## 1.0.2 - 2026-07-13

- Updated BullMQ from 5.78.0 to 5.80.2, including the upstream Job Scheduler offset fix, while aligning ioredis with BullMQ's tested 5.10.1 release.
- Fixed manual acknowledgements that settle before the worker starts waiting, preventing jobs from remaining active indefinitely.
- Simplified full queue cleanup through BullMQ's unlimited clean operation and added clear validation for incomplete global rate-limit commands.
- Rejected Cluster and MemoryDB prefixes without a Redis hash tag such as `{bull}`.
- Expanded command-dispatch regression coverage and corrected the `getDelayed` BullMQ call signature.
- Updated Node-RED development tooling, Playwright, Prettier, and GitHub Actions dependencies.

## 1.0.1 - 2026-06-10

- Fixed Node-RED shutdown and redeploy hanging while Redis is unreachable: graceful closes are now capped at one second before the underlying sockets are force-disconnected, so Ctrl-C exits promptly. This works around BullMQ `QueueEvents.close()` blocking forever on a connection that never became ready.
- `bull cmd` now connects its shared queue eagerly and reports the real Redis connection state instead of a static green "configured" dot.
- Unified the runtime status vocabulary across `bull cmd`, `bull run`, `bull events`, and `bull flow`: yellow ring `connecting`, green dot `connected`, red ring `disconnected` (replacing the mixed `BullMQ worker: error` / `Redis events: error` style texts).
- Added Node-RED 5.x support: widened the `node-red` version range to `>=4.1.0 <6` and verified the editor, runtime, and all Redis deployment topologies against Node-RED 5.0.0.
- Updated the development dependency on Node-RED to 5.0.0; development now requires Node.js 22.9+ while the published package still supports Node.js 18+ with Node-RED 4.1.x.
- Updated the CI test matrix to Node.js 22.x and 24.x to match Node-RED 5 runtime requirements.

## 1.0.0 - 2026-06-07

- Renamed the publish package to `@pauldeng/node-red-contrib-bullmq`.
- Migrated the runtime to BullMQ 5.78.0 while preserving legacy node types: `bull-queue-server`, `bull cmd`, and `bull run`.
- Added BullMQ-focused nodes for manual job acknowledgement, QueueEvents, and FlowProducer trees.
- Added Redis deployment support for standalone Redis, Redis Cluster, AWS MemoryDB, and Redis Sentinel with ACL and TLS options.
- Documented Bull v4 migration limits, unsupported BullMQ features, and operational requirements.
- Lowered the package engine floor to Node.js 18 to match Node-RED 4.x support.
