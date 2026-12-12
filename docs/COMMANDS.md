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
- `changeDelay`
- `promoteJob`
- `promoteJobs`

Add a delayed job with `msg.jobopts.delay`.

One one-off job, delayed by 10 seconds:

```js
msg.cmd = "add";
msg.jobName = "delayed";
msg.jobData = { payload: "first" };
msg.jobopts = { delay: 10000, removeOnComplete: true };
return msg;
```

A series of one-off jobs, each delayed from the time the batch is added:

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

These are ordinary jobs, not schedulers. Increasing delays make them eligible in sequence; worker availability and concurrency determine their actual start times.

For a series with exact date-times, convert each ISO-8601 timestamp to a delay when enqueueing:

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

Use timestamps with an explicit `Z` or numeric UTC offset. A past timestamp becomes immediately eligible. Delayed jobs are eligible at the requested time, but worker availability still determines when processing starts.

## Priorities

- `getPrioritized`
- `getCountsPerPriority`
- `changePriority`

Add a prioritized job with `msg.jobopts.priority`.

## Deduplication

- `getDeduplicationJobId`
- `removeDeduplicationKey`

Add deduplication options through `msg.jobopts.deduplication`.

## Job Schedulers

- `upsertJobScheduler`
- `getJobScheduler`
- `getJobSchedulers`
- `getJobSchedulersCount`
- `removeJobScheduler`

`upsertJobScheduler` uses `msg.schedulerId`, `msg.repeat`, and `msg.template`. Lookup and removal are exact-id based through `msg.schedulerId`.

Set `msg.repeat.pattern` or `msg.repeat.every`. Do not set both. The command rejects the Bull v4 fields `cron` and `utc`.

These `msg.repeat` fields are supported:

| Field         | Meaning                                                                                                                                                                                                                   | Example                                               |
| ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------- |
| `pattern`     | A cron expression.                                                                                                                                                                                                        | `{ pattern: "0 9 * * *" }`                            |
| `every`       | The time between jobs, in milliseconds.                                                                                                                                                                                   | `{ every: 5000 }`                                     |
| `tz`          | The IANA timezone of `pattern`.                                                                                                                                                                                           | `{ pattern: "0 9 * * *", tz: "Asia/Tokyo" }`          |
| `startDate`   | No job runs before this time. Use an ISO string or milliseconds. An upsert with the same `every` keeps the pending job's time.                                                                                            | `{ every: 60000, startDate: "2030-01-01T00:00:00Z" }` |
| `endDate`     | The scheduler adds no new job after this time. A job that already waits still runs. It must be in the future.                                                                                                             | `{ every: 60000, endDate: "2030-12-31T00:00:00Z" }`   |
| `limit`       | The maximum number of jobs.                                                                                                                                                                                               | `{ every: 5000, limit: 10 }`                          |
| `immediately` | Run the first job now. Use it with `pattern`. Do not combine it with `startDate`.                                                                                                                                         | `{ pattern: "0 0 1 1 *", immediately: true }`         |
| `offset`      | Shifts the `every` slots. Keep it below `every`. Without `startDate`, a positive `offset` makes the first job run at the first time after now that is a multiple of `every` plus `offset`. It has no effect on `pattern`. | `{ every: 10000, offset: 3000 }`                      |

Every job of a scheduler carries the name, data and options of `msg.template`. Its id is `repeat:<schedulerId>:<time>`. An `every` scheduler runs its first job at once, unless `startDate` or `offset` is set. Upsert an existing id to change its fields and template. The old pending job is replaced. If a new `pattern` has no run at or before `endDate`, BullMQ changes nothing.

`getJobScheduler` and `getJobSchedulers` return `key`, `name`, `next`, `iterationCount`, and each of `pattern`, `every`, `limit`, `offset`, `tz`, `startDate` and `endDate` that is set.

Removed repeatable-job command names fail with an error naming their BullMQ v6 replacement; see [MIGRATION.md](MIGRATION.md).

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

`stopAndRemoveAllJobs` removes schedulers, drains waiting/delayed jobs, and cleans inactive states. It does not claim to safely remove active jobs.

`getJobCounts` no longer includes a `paused` key in its result: BullMQ v6 removed the `paused` job state, so a paused queue's jobs count as `waiting`. Use `isPaused` to check whether the queue itself is paused.

`isPaused` and `isMaxed` each return a boolean for the queue's current state. `getVersion` returns the BullMQ version recorded against this queue in the backing store.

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

`setGlobalRateLimit` requires `msg.max` and `msg.duration`; the documented `{ max, duration }` object in `msg.payload` is also accepted.

## Logs And Metrics

- `addJobLog`
- `getJobLogs`
- `exportPrometheusMetrics`
