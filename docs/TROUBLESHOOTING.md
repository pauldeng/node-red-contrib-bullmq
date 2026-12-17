# Troubleshooting

## Worker Does Not Receive Jobs

- Confirm `bullmq run` uses the same `bullmq-queue-server` as `bullmq cmd`.
- Confirm the backend (Redis or PostgreSQL) is reachable from the Node-RED process.
- Confirm the queue name is correct.
- For scheduled jobs, BullMQ creates the next delayed job only when the previous scheduled job starts to process.

## Cluster `CROSSSLOT` Errors

Use a BullMQ prefix with a Redis Cluster hash tag, such as `{bull}`. This keeps BullMQ queue keys in the same slot for atomic operations.

## Producer Commands Wait Or Keep Failing

These are known limits. Version 2.0.0 has the same behavior.

- **A command never completes.** A Redis server accepts the TCP connection but does not answer, for example a server that does not respond or a network path that drops packets. A `bullmq cmd` or `bullmq flow` command then waits with no time limit. A Redis server that is down (connection refused) is different. The command then fails in about 1 second. Find and repair the server or the network path.
- **A Redis Cluster command never completes at startup.** The Cluster seed nodes accept the TCP connection but do not answer, so ioredis cannot find the cluster. Commands wait until ioredis finds the cluster.
- **PostgreSQL started after the deploy.** From package version 3.0.1, `bullmq cmd` and `bullmq flow` recover by themselves. The first message after PostgreSQL starts creates the queue again. Version 3.0.0 and earlier kept the failed startup until a full deploy.
- **Commands keep failing with `MaxRetriesPerRequestError` after Redis is up again.** Node-RED deployed the flow while Redis was down. Redis started after the startup check of BullMQ had failed (the first reconnect fails after about 1 second). BullMQ keeps the failed result of that check, so each `bullmq cmd` and `bullmq flow` command fails until its queue is created again. Workers and events nodes recover by themselves. To recover, do a full deploy (Deploy menu, "Full"). Or use **Restart Flows** when the editor has no pending changes. Or restart Node-RED. A deploy of the modified nodes only can keep the old queue. To prevent this problem, start Redis before Node-RED. With Docker Compose, use `depends_on` with `condition: service_healthy` and a Redis health check:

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

MemoryDB is a Cluster deployment. It normally requires TLS from an EC2 or VPC client that can reach the endpoint. Use Cluster mode, TLS, an ACL username and password, and a reachable VPC network path.

## `The PostgreSQL backend could not load the optional 'pg' package`

BullMQ could not load the `pg` driver. This package installs the driver. If the driver is missing, the package install is damaged. Reinstall the package in the Node-RED user directory, then redeploy.

The error also occurs when the environment variable `NODE_PG_FORCE_NATIVE` is set. That setting makes `pg` load the optional `pg-native` module, which this package does not install. Remove the variable from the Node-RED environment, or install `pg-native`. Then restart Node-RED.

## `PostgreSQL schema "bullmq" is not initialized`

The database has no BullMQ schema, and the configuration of this node does not let it create one. Enable **Migrations** on the queue config node, so that the node initializes the schema. Or run the PostgreSQL migrations of BullMQ against the database before you deploy. The node stays usable. It reports the error and does not hang.

## `PostgreSQL schema "bullmq" is at migration ... but this BullMQ ships up to ...`

This is a warning, not an error. An older BullMQ migrated the schema, and **Migrations** is off, so nothing updates the schema. The queue runs, but it lacks the fixes and features of the missing migrations. For example, migration 0005 fixes the order in which a `bullmq flow` parent is released. Migration 0006 adds `deduplication.reschedule`. The full text is:

```text
PostgreSQL schema "bullmq" is at migration 0004_relay, but this BullMQ ships up to 0013_get_range_ascending. It is missing fixes and features: 0005_flow_parent_release (a bullmq flow parent can be released before all its children finish), 0006_dedup_reschedule (deduplication.reschedule does nothing), 0007_obliterate_dedup_lock_order, 0008_bulk_dedup_lock_order, 0009_obliterate_bounded_dedup_locks, 0010_obliterate_finalization_lock, 0011_obliterate_producer_lock, 0012_move_active_to_wait_lock_check, 0013_get_range_ascending (getJobs can select incorrect jobs when you request a range of waiting or active jobs in ascending order). To migrate, turn Migrations on once in the queue configuration node, or run runMigrations(client, "bullmq") from the bullmq package, with a pg client of a user that can change the schema. See https://docs.bullmq.io/guide/postgresql#migrations
```

Do one of the two steps in the warning. Then deploy again. See [CONNECTIONS.md](CONNECTIONS.md#migrations) for the steps.

## PostgreSQL Schema Version Mismatch

The schema was created by a different BullMQ major version. Upgrade this package to a release that uses the required BullMQ major version. BullMQ does not support PostgreSQL schema downgrades.

## Unsupported PostgreSQL Version

BullMQ requires PostgreSQL 13 or newer. It recommends version 14 or newer. BullMQ checks the server version on connect. It reports an unsupported version before any job work, not during a job.

## PostgreSQL Connections Exhausted

PostgreSQL has a server-wide `max_connections` limit, commonly 100. Every other client shares this limit. Each BullMQ resource has one pool. A config node does not have its own pool. Worker and QueueEvents also hold one dedicated `LISTEN` connection each.

A config node that supplies `bullmq cmd`, `bullmq run`, `bullmq events`, and `bullmq flow` therefore uses up to 4 × **Pool Max** + 2 connections (10 at the default). Many queues or many Node-RED instances multiply this number. Raise `max_connections`, lower **Pool Max**, or put a connection pooler in front.

## PostgreSQL `timeout exceeded when trying to connect`

Two causes share this message, because node-postgres uses one timeout for both. Either the server is unreachable, or the pool is full and the caller waited 10 seconds for a free connection. If the database is healthy, suspect contention. Raise **Pool Max** only after you observe sustained pool waits. Worker **Concurrency** does not need a pool of the same size, because each operation releases its client. After any increase, check the total against `max_connections`.

## `bullmq events` Misses Events On PostgreSQL

On the PostgreSQL backend, `bullmq events` can skip some events when many jobs finish at the same time. BullMQ gives no warning when this occurs. In a local test with 20 000 jobs at concurrency 10, the node received 15 299 `completed` events. Redis gave all 20 000.

Do not use `bullmq events` to count jobs on PostgreSQL. If **Completion** is **Immediate**, count the `bullmq run` messages to measure job starts. If **Completion** is **Manual acknowledgement**, count the `bullmq job` messages from the `complete` action to measure completion requests. The `getJobCounts` command counts only the jobs that the queue still keeps (see Keep Completed and Keep Failed).

## PostgreSQL Events Table Keeps Growing

This is expected, and this package cannot fix it. The PostgreSQL adapter of BullMQ ignores the `maxEvents` trim argument, so event rows accumulate while the queue is in use. If a flow uses `bullmq events`, prune the table outside BullMQ.

## TLS Certificate Errors

Keep TLS verification on if possible. Provide the CA certificate or the server name that the deployment needs. On PostgreSQL, if the connection host is a hostname, node-postgres takes the TLS server name from that host. The server-name override therefore applies only if the host is a literal IP address. Disable verification only for controlled deployments that you cannot configure with a trusted CA.

## Job Scheduler Is Not Found

Job Scheduler lookup uses exact ids. Pass the id that you used at creation in `msg.schedulerId`.

## Bull v4 Queue Data Missing After Upgrade

This package does not migrate Bull v4 Redis data automatically. Drain or retire old queues before you switch production flows to BullMQ.

## Repeat Job Fires At The Wrong Hour

BullMQ v6 uses `msg.repeat.pattern` and optional `msg.repeat.tz` with `upsertJobScheduler`. Confirm the IANA timezone name. Remove and recreate each scheduler that you created with the wrong timezone.

## `cancelJob` Says No Cancellable Processor

`cancelJob` and `cancelAllJobs` need the acknowledgement behind `msg.bull.ackId`. This acknowledgement exists only for a manual-mode job that has not yet settled. Two failures look similar:

- **No usable `ackId`.** The output message of an immediate-mode job never carries an `ackId`. If you reuse an `ackId` after its job completed, failed, timed out, or was cancelled, the result is the same. The node raises a missing, stale, or already-settled acknowledgement error, not "no cancellable processor".
- **`BullMQ found no cancellable processor for job <id>`.** The `ackId` was still valid, but BullMQ had no cancellation signal for that job. BullMQ discards the cancellation signal of a job when its processor promise settles. This is a narrow race. The job completed, failed, or lost its lock after the worker sent the message and before the cancel arrived. You also see this error if the processor of `bullmq run` takes fewer than three parameters. BullMQ creates the per-job `AbortController` only when the processor declares the signal argument.
