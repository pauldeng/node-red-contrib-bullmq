# Command Reference

`bullmq cmd` reads `msg.cmd` and writes the command result to `msg.payload`.

## Jobs

- `add`
- `addBulk`
- `getJob`
- `getJobs`
- `getJobState`
- `removeJob`
- `retryJob`
- `retryJobs`

`add` uses `msg.jobName`, `msg.jobData` or `msg.payload`, and `msg.jobopts`.

`add` and `addBulk` reject repeat options. Use `upsertJobScheduler` for repeating jobs.

## Delayed Jobs

- `getDelayed`
- `getDelayedCount`
- `changeDelay`
- `promoteJob`
- `promoteJobs`

Add a delayed job with `msg.jobopts.delay`.

`getDelayedCount` returns the number of delayed jobs in `msg.payload`, as a number. Without `msg.timestamp`, it counts every delayed job. With `msg.timestamp`, it counts only the delayed jobs due _strictly before_ that time. It does not count a job due at exactly `msg.timestamp`. It also counts overdue jobs that are still delayed. This command needs BullMQ 6.7.0 or newer.

Set `msg.timestamp` to a whole number of epoch milliseconds (0 or more). You can also set it to a `Date` at or after 1970-01-01T00:00:00Z. A missing or `null` `msg.timestamp` counts every delayed job. The command rejects any other value. Examples of rejected values:

- a string
- a fraction
- a negative number
- a number larger than `Number.MAX_SAFE_INTEGER`
- `NaN`
- `Infinity`
- an invalid `Date`

On Redis, the bound is exact only for timestamps before September 2039. For a later timestamp, the Redis score of BullMQ loses precision. The command can then count a job due at exactly `msg.timestamp`.

```js
msg.cmd = "getDelayedCount";
msg.timestamp = Date.now() + 5 * 60 * 1000; // delayed jobs due before 5 minutes from now, overdue jobs included
return msg;
```

Example of a one-off job with a delay of 10 seconds:

```js
msg.cmd = "add";
msg.jobName = "delayed";
msg.jobData = { payload: "first" };
msg.jobopts = { delay: 10000, removeOnComplete: true };
return msg;
```

Example of a series of one-off jobs. The delay of each job starts when you add the batch:

```js
msg.cmd = "addBulk";
msg.payload = [
  {
    name: "delayed-1",
    data: { payload: "first" },
    opts: { delay: 10000, removeOnComplete: true },
  },
  {
    name: "delayed-2",
    data: { payload: "second" },
    opts: { delay: 20000, removeOnComplete: true },
  },
  {
    name: "delayed-3",
    data: { payload: "third" },
    opts: { delay: 30000, removeOnComplete: true },
  },
];
return msg;
```

These jobs are ordinary jobs, not schedulers. Longer delays make the jobs eligible one after the other. The availability of workers and the concurrency set the actual start times.

For a series with exact date-times, convert each ISO-8601 timestamp to a delay before you add the jobs. Example:

```js
const schedule = [
  { at: "2030-01-01T09:00:00+11:00", payload: "first" },
  { at: "2030-01-01T09:15:00+11:00", payload: "second" },
  { at: "2030-01-01T09:30:00+11:00", payload: "third" },
];
const now = Date.now();

msg.cmd = "addBulk";
msg.payload = schedule.map(({ at, payload }, index) => ({
  name: `scheduled-${index + 1}`,
  data: { payload, scheduledFor: at },
  opts: {
    delay: Math.max(0, Date.parse(at) - now),
    removeOnComplete: true,
  },
}));
return msg;
```

Use timestamps with an explicit `Z` or numeric UTC offset. A past timestamp makes the job eligible at once. A delayed job is eligible at the requested time. The availability of workers still sets when the job starts.

## Priorities

- `getPrioritized`
- `getCountsPerPriority`
- `changePriority`

Add a prioritized job with `msg.jobopts.priority`. A lower number runs first: `priority: 1` runs before `priority: 5`. A job without a priority (`0`) runs before all prioritized jobs. `changePriority` needs `msg.jobId` (the id that `add` returned) and `msg.priority`.

```js
msg.cmd = "changePriority";
msg.jobId = "<id from add>";
msg.priority = 1;
return msg;
```

Guide: [BullMQ prioritized jobs](https://docs.bullmq.io/guide/jobs/prioritized).

## Retries

`msg.jobopts.attempts` is the total number of tries. `msg.jobopts.backoff` is the wait before each retry. A number gives a fixed wait in milliseconds. `{ type: "fixed", delay }` does the same. `{ type: "exponential", delay }` doubles the wait each time. With `attempts: 3`, a job that fails runs 3 times. It has two retries and then it fails.

A retry happens only when the job fails. A `bullmq run` node in Immediate mode completes the job when it sends the message. To retry a failed step later in the flow, use Completion Manual acknowledgement. Wire the error path to a `bullmq job` node with Action `fail`. Wire the success path to a `bullmq job` node with Action `complete`. If you do not, the job fails the current attempt when Ack Timeout ends. Ack Timeout `0` waits without a limit. BullMQ runs the job again only if it has attempts left.

```js
msg.cmd = "add";
msg.payload = { url: "https://example.com" };
msg.jobopts = { attempts: 3, backoff: { type: "exponential", delay: 1000 } };
return msg;
```

Guide: [BullMQ retrying failing jobs](https://docs.bullmq.io/guide/retrying-failing-jobs).

## Deduplication

- `getDeduplicationJobId`
- `removeDeduplicationKey`

Add deduplication options through `msg.jobopts.deduplication`. While the deduplication id is active, a second `add` with the same `id` does not create a job. BullMQ emits a `deduplicated` event instead. After the id expires (`ttl`), an `add` with the same id creates a job. With `replace: true`, BullMQ creates the new job, removes the delayed job, and emits `deduplicated`.

| Option       | Meaning                                                                                                               |
| ------------ | --------------------------------------------------------------------------------------------------------------------- |
| `id`         | The deduplication id. Required.                                                                                       |
| `ttl`        | The time in milliseconds that the id blocks duplicates. Without `ttl`, the id blocks duplicates until the job ends.   |
| `extend`     | When `true`, each duplicate add restarts the `ttl` time.                                                              |
| `replace`    | When `true`, the new job replaces the existing job. This works only while the existing job is delayed.                |
| `reschedule` | When `true`, a duplicate add gives the existing job the delay of the new add. The existing job keeps its id and data. |

`reschedule` acts only while the existing job is delayed. `replace: true` overrides `reschedule`.

Rules for deduplication:

- On Redis, BullMQ checks an existing `jobId` before it checks `deduplication.id`. A fixed `jobId` on every add gives a `duplicated` event and keeps the original run time, even with `reschedule: true`. Do not set a fixed `jobId` when you use deduplication.
- `extend`, `replace` and `keepLastIfActive` change when the id expires and whether BullMQ emits `deduplicated`. The result depends on the job state (delayed, waiting, active or paused) and on the backend. Do not use the `deduplicated` event or the `ttl` as proof that BullMQ kept or dropped a job. A follow-up job that `keepLastIfActive` saves becomes a job only after the active job ends. Until then, no command shows it. For the details, see the [BullMQ deduplication guide](https://docs.bullmq.io/guide/jobs/deduplication).
- On PostgreSQL, `reschedule` needs BullMQ migration 0006. With **Migrations** off, apply the BullMQ 6.7.15 migrations before you use `reschedule`. BullMQ accepts an older schema without an error. On an older schema, the second add returns the first job id, but the run time does not move.

Debounce example. Each new add with the same id moves the delayed job to a new run time:

```js
msg.cmd = "add";
msg.jobName = "report";
msg.payload = { customerId: "customer-42" };
msg.jobopts = {
  delay: 5000,
  deduplication: { id: "customer-42-report", reschedule: true },
};
return msg;
```

## Job Schedulers

- `upsertJobScheduler`
- `getJobScheduler`
- `getJobSchedulers`
- `getJobSchedulersCount`
- `removeJobScheduler`

`upsertJobScheduler` uses `msg.schedulerId`, `msg.repeat`, and `msg.template`. Lookup and removal use the exact id in `msg.schedulerId`, spaces included. Job commands also use the exact `msg.jobId`.

Set `msg.repeat.pattern` or `msg.repeat.every`. Do not set both. The command rejects the Bull v4 fields `cron` and `utc`.

The command accepts these `msg.repeat` fields:

| Field         | Meaning                                                                                                                                                                                                                                                                                                                                                     | Example                                               |
| ------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------- |
| `pattern`     | A cron expression.                                                                                                                                                                                                                                                                                                                                          | `{ pattern: "0 9 * * *" }`                            |
| `every`       | The time between jobs, in milliseconds.                                                                                                                                                                                                                                                                                                                     | `{ every: 5000 }`                                     |
| `tz`          | The IANA timezone of `pattern`.                                                                                                                                                                                                                                                                                                                             | `{ pattern: "0 9 * * *", tz: "Asia/Tokyo" }`          |
| `startDate`   | No job runs before this time. Use an ISO string or milliseconds. An upsert with the same `every` keeps the pending job's time.                                                                                                                                                                                                                              | `{ every: 60000, startDate: "2030-01-01T00:00:00Z" }` |
| `endDate`     | The scheduler adds no new job after this time. A job that already waits still runs. It must be in the future.                                                                                                                                                                                                                                               | `{ every: 60000, endDate: "2030-12-31T00:00:00Z" }`   |
| `limit`       | The maximum number of jobs.                                                                                                                                                                                                                                                                                                                                 | `{ every: 5000, limit: 10 }`                          |
| `immediately` | Run the first job now. Use it with `pattern`. Do not combine it with `startDate`.                                                                                                                                                                                                                                                                           | `{ pattern: "0 0 1 1 *", immediately: true }`         |
| `offset`      | Shifts the `every` slots. Keep it below `every`. For a new `every` scheduler without `startDate`, a positive `offset` makes the first job due at the earliest time after now that equals `(n × every) + offset`, where `n` is a whole number. With the example, the slots are at 3, 13, 23 seconds and so on in each minute. It has no effect on `pattern`. | `{ every: 10000, offset: 3000 }`                      |

Every job of a scheduler carries the name, data and options of `msg.template`. The job id is `repeat:<schedulerId>:<time>`. An `every` scheduler runs its first job at once, unless you set `startDate` or `offset`. Upsert an existing id to change its fields and template. BullMQ replaces the old pending job. If a new `pattern` has no run at or before `endDate`, BullMQ changes nothing.

### Cron patterns

BullMQ parses `msg.repeat.pattern` with [cron-parser](https://github.com/harrisiirak/cron-parser). A pattern has 5 or 6 fields. A 6-field pattern starts with an optional seconds field. The order is second, minute, hour, day of month, month, day of week.

| Pattern          | Scheduled               |
| ---------------- | ----------------------- |
| `*/10 * * * * *` | every 10 seconds        |
| `0 30 9 * * 1-5` | at 09:30:00 on weekdays |

A time is a schedule, not a guarantee. BullMQ adds the next job when the current job starts. A busy worker can skip slots.

```js
msg.cmd = "upsertJobScheduler";
msg.schedulerId = "weekday-report";
msg.repeat = { pattern: "0 30 9 * * 1-5", tz: "UTC" };
msg.template = { name: "report", data: { payload: "daily" } };
return msg;
```

Set `tz`. Without it, the pattern uses the time zone of the Node-RED server. Quartz syntax is different from cron-parser syntax. In cron-parser, `?` means the same as `*`, Monday is `1`, and Sunday is `0` or `7`. In Quartz, Sunday is `1`. Use day names (`MON-FRI`) to avoid the mistake. A Quartz year field does not work.

To see the next run time, send `getJobScheduler` with the same `msg.schedulerId` and read `next`. The [nodecron tester](https://www.nodecron.com/cron-tester.html) describes a 6-field expression (seconds first) in plain English. It does not show run times.

When BullMQ rejects a pattern, the node reports an error. If no Catch node handles the error, the error shows in the Debug sidebar and the Node-RED log. If a Catch node handles the error, the error goes only to the Catch nodes. The node does not log it. To see the error in both places, wire the Catch node to a Debug node. In the Debug node, set Output to `msg.error.message`. Then select the debug window and the system console. Guide: [BullMQ repeat strategies](https://docs.bullmq.io/guide/job-schedulers/repeat-strategies).

`getJobScheduler` and `getJobSchedulers` return `key`, `name`, `next`, `iterationCount`, and each of `pattern`, `every`, `limit`, `offset`, `tz`, `startDate` and `endDate` that is set.

A removed repeatable-job command name fails with an error. The error gives the BullMQ v6 replacement. See [MIGRATION.md](MIGRATION.md).

## Queue Administration

- `getJobCounts`
- `pause`
- `resume`
- `isPaused`
- `isMaxed`
- `drain`
- `clean`
- `stopAndRemoveAllJobs`
- `getVersion`

`clean` removes old jobs in one state. `msg.grace` is the minimum age in milliseconds (default `0`). `msg.limit` is the number of jobs to remove (default `1000`). `0` means no limit. BullMQ removes jobs in batches of up to 10000. With a limit of 10000 or less, it removes at most `msg.limit` jobs. With a higher limit, it can remove more.

`msg.state` is `completed` (default), `failed`, `delayed`, `prioritized`, `wait` (or `waiting`) or `active`. Do not use `paused`. Do not clean `active` on PostgreSQL. On PostgreSQL, a `clean` of `active` counts `msg.grace` from the enqueue time and ignores the job lock. It can remove a job that a worker runs. Redis skips locked jobs. `msg.payload` holds the ids of the removed jobs.

`clean` does not remove a job scheduler or its next job. Use `removeJobScheduler`. Do not clean a queue that holds flow jobs. BullMQ can delete a parent, run it without a child's result, or remove child results that a parent still needs. `msg.payload` does not list these changes. The Keep Completed and Keep Failed fields of the queue config node remove jobs automatically.

```js
msg.cmd = "clean";
msg.grace = 3600000; // older than 1 hour
msg.limit = 100;
msg.state = "failed";
return msg;
```

Guides: [auto removal of jobs](https://docs.bullmq.io/guide/queues/auto-removal-of-jobs) and [removing jobs](https://docs.bullmq.io/guide/queues/removing-jobs).

`stopAndRemoveAllJobs` removes schedulers, drains waiting and delayed jobs, and cleans inactive states. It gives no guarantee that it removes active jobs safely.

`getJobCounts` no longer includes a `paused` key in its result. BullMQ v6 removed the `paused` job state, so the jobs of a paused queue count as `waiting`. Use `isPaused` to check whether the queue itself is paused.

`isPaused` and `isMaxed` each return a boolean for the current state of the queue. `getVersion` returns the BullMQ version that BullMQ recorded for this queue in the backing store.

## Concurrency And Rate Limits

- `setGlobalConcurrency`
- `getGlobalConcurrency`
- `removeGlobalConcurrency`
- `setGlobalRateLimit`
- `getGlobalRateLimit`
- `removeGlobalRateLimit`
- `rateLimit`
- `getRateLimitTtl`
- `removeRateLimitKey`

Three settings limit the work. The Concurrency of a `bullmq run` node limits the jobs that one worker runs at the same time. A global concurrency (`setGlobalConcurrency` with `msg.concurrency`) limits the active jobs of the queue across all workers. A rate limit (`setGlobalRateLimit`, or the Limiter fields of `bullmq run`) limits the jobs that start in a time window. Guides: [concurrency](https://docs.bullmq.io/guide/workers/concurrency), [global concurrency](https://docs.bullmq.io/guide/queues/global-concurrency) and [rate limiting](https://docs.bullmq.io/guide/rate-limiting).

When both a global rate limit and the Limiter fields of a `bullmq run` node are set, the result depends on the backend. On Redis, BullMQ uses the global maximum and duration. On PostgreSQL, it uses the global maximum with the Limiter Duration of the node. Leave the Limiter fields blank when you use a global rate limit. `setGlobalRateLimit` needs `max` and `duration`. For each value, the command reads `msg.max` or `msg.duration` first. If that field is not set, it reads `msg.payload.max` or `msg.payload.duration`.

## Logs And Metrics

- `addJobLog`
- `getJobLogs`
- `exportPrometheusMetrics`
