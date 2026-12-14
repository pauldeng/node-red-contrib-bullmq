# Migration Guide

Package 2.0.0 is a breaking BullMQ v6 release. For an upgrade from 2.x, see [2.x to 3.0.0](#2x-to-300). It does not register the old Bull node types. It does not accept the old command, job-id, or repeatable-job aliases. The package does not migrate existing Bull v4 and BullMQ v5 queue data.

## Before Upgrading

- Drain the Bull v4 jobs, or decide what to do with them.
- Remove the repeatable-job definitions while the previous BullMQ package version still runs.
- Export the flows before you change node types and message shapes.

Bull and BullMQ do not provide a supported Redis data migration contract. Do not assume that existing delayed, waiting, active, completed, or repeatable keys are usable after this upgrade.

## Flow Changes

Rename every node type:

| Old type            | BullMQ v6 type        |
| ------------------- | --------------------- |
| `bull-queue-server` | `bullmq-queue-server` |
| `bull cmd`          | `bullmq cmd`          |
| `bull run`          | `bullmq run`          |
| `bull job`          | `bullmq job`          |
| `bull events`       | `bullmq events`       |
| `bull flow`         | `bullmq flow`         |

Replace `msg.command` with `msg.cmd` and `msg.jobid` with `msg.jobId`. The removed fields now cause explicit errors. These native commands replace the removed repeatable aliases:

| Removed command          | BullMQ v6 command       |
| ------------------------ | ----------------------- |
| `getRepeatableJobs`      | `getJobSchedulers`      |
| `count`                  | `getJobSchedulersCount` |
| `getRepeatableJobByKey`  | `getJobScheduler`       |
| `removeRepeatableByKey`  | `removeJobScheduler`    |
| `add` with `opts.repeat` | `upsertJobScheduler`    |

Job Scheduler lookup and removal require the exact id in `msg.schedulerId`.

## Scheduler Shape

Replace the old repeat shape:

```js
msg.cmd = "add";
msg.jobopts = {
  jobId: "heartbeat",
  repeat: { cron: "*/1 * * * *", utc: true },
};
```

with these BullMQ v6 inputs:

```js
msg.cmd = "upsertJobScheduler";
msg.schedulerId = "heartbeat";
msg.repeat = { pattern: "*/1 * * * *", tz: "UTC" };
msg.template = {
  name: "heartbeat",
  data: { payload: "scheduled heartbeat" },
};
```

Use `pattern`, not `cron`, and `tz`, not `utc`.

## Other BullMQ v6 Changes

- `job.getState()` no longer returns `paused`. Jobs in a paused queue report `waiting`. Use `isPaused` for the queue state.
- `getJobCounts` no longer includes a `paused` key.
- Flow children without an explicit `opts.jobId` receive UUIDs, not incremental numeric ids.
- The default event filter includes `retries-exhausted`.

## 2.x to 3.0.0

Package 3.0.0 keeps the 2.0.0 node types, commands and message shapes. Most flows that run on 2.0.0 need no change. On PostgreSQL, `getJobCounts` now includes waiting jobs in the `waiting` count of a paused queue. If a flow uses that count, check its behavior after the upgrade. The upgrade needs these steps.

1. **Use Node.js 24 or later.** The package needs `node >= 24`. Package 3.0.0 does not support Node.js 22. CI tests Node.js 24.0.0 and 26.x.
2. **Remove a separate `pg` installation (optional).** Package 3.0.0 installs `pg` (exact version 8.23.1) with the package. You do not install it separately. If you installed `pg` yourself in the Node-RED user directory, you can remove it.
3. **Redis connections.** The package uses ioredis 6.1.1. It uses RESP3 by default. ioredis uses RESP2 when it connects to Redis 5. The package does not set `protocol`.

   The tested Redis ACLs need no extra `+hello` permission. If a Redis server returns `NOPERM` for `HELLO 3`, the connection fails. See [docs/CONNECTIONS.md](CONNECTIONS.md).

4. **Migrate the PostgreSQL schema.** Package 3.0.0 uses BullMQ 6.7.14. It adds the migrations `0003_dedup_stale_key` to `0013_get_range_ascending`. If **Migrations** is on, the first connection updates the schema. If **Migrations** is off, apply all BullMQ 6.7.14 migrations before you deploy package 3.0.0.

   Use BullMQ 6.7.14 for the manual migration. To use the script in [docs/CONNECTIONS.md](CONNECTIONS.md#migrations), install package 3.0.0 first. Deploy only after the migration finishes. To use a separate installation of BullMQ 6.7.14, import `runMigrations` from that installation. The migration steps of package 2.0.0 use BullMQ 6.3.1 and stop at `0002`. Make sure that the migration record reaches `0013` before you deploy with **Migrations** off. BullMQ accepts the older schema without an error. But existing behavior and new features both need the newer SQL. For example, migration 0005 fixes the order in which a `bullmq flow` parent is released, and migration 0006 adds `deduplication.reschedule`. Without migration 0013, `getJobs` can select incorrect jobs when you request an ascending range of waiting or active jobs. We recommend that you turn **Migrations** on.

   If **Migrations** is off, the package checks the schema when a PostgreSQL connection starts. If the check finds an older schema, the node writes a warning. The warning gives the schema name, the last migration in the schema, and the last migration in BullMQ. To migrate and stop the warning, do the steps in [docs/CONNECTIONS.md](CONNECTIONS.md#migrations).

5. **Update checks that match legacy command errors.** `count`, `getRepeatableJobs`, `getRepeatableJobByKey` and `removeRepeatableByKey` now fail with the generic `Unsupported bullmq cmd` error. The error no longer names the replacement. Use the commands in the table in [Flow Changes](#flow-changes).

After you update the flows, run them against a non-production Redis deployment. Do this before you upgrade production.
