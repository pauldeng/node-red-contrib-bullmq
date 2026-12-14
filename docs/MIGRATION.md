# Migration Guide

Package 2.0.0 is a breaking BullMQ v6 release. It does not register the old Bull node types. It does not accept the old command, job-id, or repeatable-job aliases. The package does not migrate existing Bull v4 and BullMQ v5 queue data.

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

## The `pg` Driver (3.0.0)

Package 3.0.0 installs `pg` (exact version 8.23.1) with the package. You do not install it separately. If you installed `pg` yourself in the Node-RED user directory, you can remove it.

## PostgreSQL Schema (3.0.0)

Package 3.0.0 uses BullMQ 6.7.14. If **Migrations** is on, the first connection updates the schema. If **Migrations** is off, apply all BullMQ 6.7.14 migrations before you deploy package 3.0.0. BullMQ accepts the older schema without an error. But existing behavior and new features both need the newer SQL. For example, migration 0005 fixes the order in which a `bullmq flow` parent is released, and migration 0006 adds `deduplication.reschedule`. If you do not apply them, each node that connects to an older schema writes a warning that names the schema, the latest applied migration, and the latest shipped migration. To stop the warning, do the steps in [docs/CONNECTIONS.md](CONNECTIONS.md#migrations).

After you update the flows, run them against a non-production Redis deployment. Do this before you upgrade production.
