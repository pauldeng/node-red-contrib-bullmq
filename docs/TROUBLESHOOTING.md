# Troubleshooting

## Worker Does Not Receive Jobs

- Confirm `bullmq run` uses the same `bullmq-queue-server` as `bullmq cmd`.
- Confirm the backend (Redis or PostgreSQL) is reachable from the Node-RED process.
- Confirm the queue name is correct.
- For scheduled jobs, BullMQ creates the next delayed job only as the previous scheduled job starts processing.

## Cluster `CROSSSLOT` Errors

Use a BullMQ prefix with a Redis Cluster hash tag, such as `{bull}`. This keeps BullMQ queue keys in the same slot for atomic operations.

## Producer Commands Wait Or Keep Failing

These are known limits. Version 2.0.0 has the same behavior.

- **A command never completes.** A Redis server accepts the TCP connection but does not answer, for example a hung server or a network path that drops packets. A `bullmq cmd` or `bullmq flow` command then waits with no time limit. A Redis server that is down (connection refused) is different: the command fails in about 1 second. Find and repair the server or the network path.
- **A Redis Cluster command never completes at startup.** The Cluster seed nodes accept the TCP connection but do not answer, so ioredis cannot find the cluster. Commands wait until ioredis finds the cluster.
- **Commands keep failing with `MaxRetriesPerRequestError` after Redis is up again.** Node-RED deployed the flow while Redis was down, and Redis came up after BullMQ's startup check had failed (the first reconnect fails after about 1 second). BullMQ keeps the failed result of that check, so each `bullmq cmd` and `bullmq flow` command fails until its queue is created again. Workers and events nodes recover by themselves. To recover, do a full deploy (Deploy menu, "Full"), use **Restart Flows** when the editor has no pending changes, or restart Node-RED. A deploy of modified nodes only can keep the old queue. To prevent it, start Redis before Node-RED. With Docker Compose, use `depends_on` with `condition: service_healthy` and a Redis health check:

  ```yaml
  services:
    redis:
      image: redis:8-alpine
      healthcheck:
        test: ["CMD", "redis-cli", "-e", "ping"]
        interval: 2s
    node-red:
      image: nodered/node-red
      depends_on:
        redis:
          condition: service_healthy
  ```

## MemoryDB Connection Hangs

MemoryDB is a Cluster deployment and normally requires TLS from an EC2/VPC client that can reach the endpoint. Use Cluster mode, TLS, ACL username/password, and a reachable VPC network path.

## `The PostgreSQL backend could not load the optional 'pg' package`

BullMQ could not load the `pg` driver. The driver is installed with this package, so a missing driver means that the package install is damaged: reinstall the package in the Node-RED user directory, then redeploy. The error also occurs when the environment variable `NODE_PG_FORCE_NATIVE` is set. That setting makes `pg` load the optional `pg-native` module, which this package does not install. Remove the variable from the Node-RED environment, or install `pg-native`, then restart Node-RED.

## `PostgreSQL schema "bullmq" is not initialized`

The database has no BullMQ schema and this node was told not to create one. Either enable **Migrations** on the queue config node so it initialises the schema, or run BullMQ's PostgreSQL migrations against the database yourself before deploying. The node stays usable and reports the error rather than hanging.

## `PostgreSQL schema "bullmq" is at migration ... but this BullMQ ships up to ...`

This is a warning, not an error. The schema was migrated by an older BullMQ, and **Migrations** is off, so nothing brings it up to date. The queue runs, but it lacks the fixes and features of the missing migrations. For example, migration 0005 fixes the order in which a `bullmq flow` parent is released, and migration 0006 adds `deduplication.reschedule`. The full text is:

```text
PostgreSQL schema "bullmq" is at migration 0004_relay, but this BullMQ ships up to 0013_get_range_ascending. It is missing fixes and features: 0005_flow_parent_release (a bullmq flow parent can be released before all its children finish), 0006_dedup_reschedule (deduplication.reschedule does nothing), 0007_obliterate_dedup_lock_order, 0008_bulk_dedup_lock_order, 0009_obliterate_bounded_dedup_locks, 0010_obliterate_finalization_lock, 0011_obliterate_producer_lock, 0012_move_active_to_wait_lock_check, 0013_get_range_ascending (getJobs can select incorrect jobs when you request a range of waiting or active jobs in ascending order). To migrate, turn Migrations on once in the queue configuration node, or run runMigrations(client, "bullmq") from the bullmq package, with a pg client of a user that can change the schema. See https://docs.bullmq.io/guide/postgresql#migrations
```

Do one of the two steps in the warning, then deploy again. See [CONNECTIONS.md](CONNECTIONS.md#migrations) for the steps.

## PostgreSQL Schema Version Mismatch

The schema was created by a different BullMQ major version. Upgrade this package to a release using the required BullMQ major; PostgreSQL schema downgrades are not supported.

## Unsupported PostgreSQL Version

BullMQ requires PostgreSQL 13 or newer, and recommends 14+. The server version is checked on connect, so this is reported before any job work rather than discovered mid-job.

## PostgreSQL Connections Exhausted

PostgreSQL has a server-wide `max_connections` ceiling, commonly 100, shared with every other client. There is one pool per BullMQ resource rather than one per config node; Worker and QueueEvents also hold one dedicated `LISTEN` connection each. A config node feeding `bullmq cmd`, `bullmq run`, `bullmq events`, and `bullmq flow` therefore costs up to 4 × **Pool Max** + 2 connections — 10 at the default — and many queues or many Node-RED instances multiply that. Raise `max_connections`, lower **Pool Max**, or put a pooler in front.

## PostgreSQL `timeout exceeded when trying to connect`

Two different causes share this message, because node-postgres uses one timeout for both. Either the server is unreachable, or the pool is full and the caller waited 10 seconds for a free connection. Suspect contention when the database is healthy. Raise **Pool Max** only after observing sustained pool waits; worker **Concurrency** does not require a one-to-one pool size because each operation releases its client. Re-check the total against `max_connections` after any increase.

## PostgreSQL Events Table Keeps Growing

Expected, and not fixable from here: BullMQ's PostgreSQL adapter ignores the `maxEvents` trim argument, so event rows accumulate for as long as the queue is used. Prune the table out of band if a flow relies on `bullmq events`.

## TLS Certificate Errors

Keep TLS verification enabled when possible. Provide the CA certificate or server name the deployment needs. On PostgreSQL, node-postgres takes the TLS server name from the connection host when that host is a hostname, so the server-name override only applies when the host is a literal IP address. Disable verification only for controlled deployments that cannot be configured with a trusted CA.

## Job Scheduler Is Not Found

Job Scheduler lookup uses exact ids. Pass the id used during creation in `msg.schedulerId`.

## Bull v4 Queue Data Missing After Upgrade

Bull v4 Redis data is not automatically migrated. Drain or retire old queues before switching production flows to BullMQ.

## Repeat Job Fires At The Wrong Hour

BullMQ v6 uses `msg.repeat.pattern` and optional `msg.repeat.tz` with `upsertJobScheduler`. Confirm the IANA timezone name and remove/recreate any scheduler created with the wrong timezone.

## `cancelJob` Says No Cancellable Processor

`cancelJob`/`cancelAllJobs` need the acknowledgement behind `msg.bull.ackId`, which only exists for a manual-mode job that has not yet settled. Two different failures look similar:

- No usable `ackId` at all — an immediate-mode job's output message never carries one, and reusing an `ackId` after its job already completed, failed, timed out, or was already cancelled fails the same way. This raises a missing/stale/already-settled acknowledgement error, not "no cancellable processor".
- `BullMQ found no cancellable processor for job <id>` — the `ackId` was still valid, but BullMQ was no longer tracking a cancellation signal for that job. BullMQ stops tracking a job the moment its processor promise settles, so this is a narrow race: the job completed, failed, or lost its lock between the worker sending the message and the cancel arriving. It is also what you would see if `bullmq run`'s processor were ever changed to take fewer than three parameters, because BullMQ only creates the per-job `AbortController` when the processor declares the signal argument.
