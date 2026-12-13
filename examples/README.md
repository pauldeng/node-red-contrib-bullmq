# Examples

Import these files from the Node-RED editor with **Import > Clipboard**.

## `example_flow.json`

End-to-end BullMQ v6 flow for the `basecasts` queue. It includes a native Job Scheduler pattern, plus basic events, manual acknowledgement, and flow examples.

## `bullmq_features.json`

Small BullMQ feature examples that all use one local Redis queue config named `bullmq-features`.

- Delay: `delay: send later` sets `msg.jobopts.delay = 10000`.
- Delay batch: `delay: series of one-off jobs` sends `addBulk` jobs with increasing delays.
- Date-time batch: `delay: series at exact date-times` converts explicit ISO-8601 timestamps to delays. Replace the sample 2030 timestamps before running it.
- Priority: `priority: high priority` sets `msg.jobopts.priority = 1`.
- Deduplication: `dedupe: same job once` sets `msg.jobopts.deduplication.id` from `msg.payload`.
- Rate limit: `rate limit: 2 per second` sends `msg.cmd = "setGlobalRateLimit"` with `{ "max": 2, "duration": 1000 }`.
- Scheduler: `scheduler: every minute` uses `upsertJobScheduler` with `msg.repeat.pattern`.
- Events: the `bullmq events` node emits completed, failed, delayed, deduplicated, duplicated, and progress events.
- Manual acknowledgement: `manual ack worker` sends a job through `bullmq job` progress and complete actions.
- Cancel: `cancel: stop running job` demonstrates BullMQ v6 cooperative cancellation on its own `bullmq-cancel` queue, with its own manual-mode worker. It is deliberately separate from the manual ack demo: a `cancelJob` node sharing that worker would cancel the very job the acknowledgement demo is completing.
- Metrics: `metrics: exportPrometheusMetrics` sends `msg.cmd = "exportPrometheusMetrics"` and returns a Prometheus-formatted string.
- Flow: `flow: parent plus child` sends a parent/child tree to `bullmq flow`.

Point `bullmq-features` at your Redis deployment before deploying the flow.

## `postgres_backend.json`

The same add/run flow on the PostgreSQL backend, for the `pgcasts` queue. It exists to show what changes when the backend does: only the queue config node.

- The config node sets `backend` to `postgres` with `database`, `username`, `schema`, `max` and `migrate`, and leaves the Redis-only fields (`deployment`, `db`, `clusterNodes`, `sentinels`, `prefix`) empty so switching the selector back to Redis needs no cleanup.
- `add order job` and `handle order` use exactly the same `msg.cmd`, job options and worker message shape as the Redis examples. Nothing in a producer or worker flow is backend-specific.
- Install `pg` first (`npm install pg`). It is an optional peer dependency, so a missing install is reported on first use with the command to run.
- Set the password on the config node before deploying; a shipped flow carries no credential.

## `scheduled_notifications.json`

Scheduling a series of user notifications on the `notifycasts` queue, and delivering each one to a worker. Both halves share one queue and one worker.

- `notify: schedule user series` builds one delayed job per notification from a per-user schedule of explicit ISO-8601 instants, and enqueues the whole series with a single `addBulk`. BullMQ delays in milliseconds rather than at an absolute time, so each instant is converted to a delay at enqueue time; an instant already in the past becomes a delay of `0` and is delivered immediately. Send your own schedule as `msg.payload` in the same shape -- the built-in sample dates are placeholders.
- Each job gets a `jobId` derived from the user, the notification type and the scheduled instant, so re-sending the same schedule cannot double-book a notification. The instant is used as epoch milliseconds and the parts joined with `-`, because BullMQ rejects a custom job id containing `:`.
- `notify: cron daily digest` sends `upsertJobScheduler` with a six-field cron `msg.repeat.pattern` (the leading field is seconds) and `msg.repeat.tz`, carrying the notification in `msg.template.data` so every generated job arrives with it.
- `notify: remove cron digest` sends `removeJobScheduler`. A Job Scheduler outlives a redeploy, so an example that creates one needs a way to remove it.
- `notification worker` is an immediate-mode `bullmq run` node; `deliver notification` reads the notification out of `msg.payload.message` and sets `msg.topic` to `userId/type`.

A delayed job's time is when it becomes _eligible_, not a guaranteed start: worker availability and concurrency still decide when it actually runs.

Point `notifycasts` at your Redis or PostgreSQL deployment before deploying the flow.

## `repeatable_jobs.json`

Native BullMQ v6 Job Scheduler commands for the `basecasts` queue.

- `scheduler: upsert basecasts job` sends `upsertJobScheduler` with `msg.schedulerId`, `msg.repeat.pattern`, `msg.repeat.tz`, and `msg.template`.
- `scheduler: upsert with timezone` demonstrates an IANA timezone in `msg.repeat.tz`.
- Two cron patterns to try: `*/10 * * * * *` is scheduled every 10 seconds, and `0 30 9 * * 1-5` is scheduled at 09:30:00 on weekdays. A time is a schedule, not a guarantee: BullMQ adds the next job when the current job starts, so a busy worker can skip slots. BullMQ reads patterns with [cron-parser](https://github.com/harrisiirak/cron-parser). The [nodecron tester](https://www.nodecron.com/cron-tester.html) reads a 6-field expression back in plain English. A 6-field pattern starts with an optional seconds field. Quartz day numbers differ: Sunday is `1` in Quartz, so use `MON-FRI` instead of numbers. Guide: [BullMQ repeat strategies](https://docs.bullmq.io/guide/job-schedulers/repeat-strategies).
- `scheduler: getJobSchedulers` lists Job Schedulers.
- `scheduler: getJobSchedulersCount` counts Job Schedulers.
- `scheduler: getJobScheduler` reads the exact scheduler id from `msg.payload` into `msg.schedulerId`.
- `scheduler: removeJobScheduler` removes that exact scheduler id.
- `scheduler: repeat.<field>` shows one supported `msg.repeat` field each: `pattern`, `every`, `tz`, `startDate`, `endDate`, `limit`, `immediately` and `offset`. Each one upserts its own scheduler id, `example-<field>`. Set `pattern` or `every`, not both. `startDate` carries a sample 2030 date, so replace it before you run the flow. `endDate` is 30 days from the click.
- `scheduler: stopAndRemoveAllJobs` removes schedulers and cleans inactive jobs.

Use the add inject first, then inspect with get/count/get-by-key. Use remove-by-key for one scheduler or stopAndRemoveAllJobs for full cleanup.

## `delayed_jobs.json`

Delayed jobs on the `delaycasts` queue, and a step job on the `delaysteps` queue. Each queue has its own worker. Click the Inject nodes from top to bottom.

- `delay: add job with delay` sends `add` with `msg.jobopts.delay` of ten minutes and the job id `delayed-report`.
- `delay: getJobState` shows the state `delayed`.
- `delay: getDelayed` lists the waiting delayed jobs.
- `delay: getDelayedCount` sends `getDelayedCount` without `msg.timestamp`. The reply in `msg.payload` is the number of every delayed job in the queue. It is `1` when `delayed-report` is the only delayed job, for example on a new queue. Other delayed jobs, such as `debounce-report` from the debounce steps, add to the count without `msg.timestamp`. They add to a count with `msg.timestamp` only when they are due before that time.
- `delay: getDelayedCount before +5 minutes` sets `msg.timestamp` to five minutes from now. The command counts only the delayed jobs due strictly before that time. When you click this node less than five minutes after you add the job, the job is due after the bound, and the reply is `0`.
- `delay: getDelayedCount before +20 minutes` sets `msg.timestamp` to 20 minutes from now. The reply is `1` while `delayed-report` is still delayed, that is, less than ten minutes after you add it.
- `delay: changeDelay to 5 minutes` sets a new delay with `msg.delay`.
- `delay: promoteJob (run now)` makes the job run at once. The `delay: worker` node sends it to the debug node.
- `delay: add a second delayed job` adds the job `delayed-report-2`, so the next node has a job to promote.
- `delay: promoteJobs (run all now)` promotes every delayed job, and the worker runs them at once.
- `debounce: add job (5 minute delay)` adds the job `debounce-report` with `deduplication: { id, reschedule: true }` and a delay of five minutes.
- `debounce: add again (10 minute delay)` sends the same add with a delay of ten minutes. BullMQ does not create a second job. The first job keeps its id and data, and its delay changes to ten minutes. Each new add moves the run time again, so the job runs only after the adds stop. `reschedule` works only while the job is delayed, and `replace: true` overrides it.
- `step: add order job` adds a job with `msg.jobData.step` set to `first`. The `step: manual worker` node runs in manual mode. It records `step: second` with `updateData`, and then delays the job with `moveToDelayed` and `msg.delay`. BullMQ delivers the job again one second later. The second delivery completes the job. This is the process-step pattern in `docs/NODE_GUIDE.md`.

A job id must be new. BullMQ ignores an `add` whose job id still exists, so wait until the completed job is gone before you add `delayed-report` again. The two delay add nodes set `removeOnComplete`, so a finished job leaves the queue. The step add node builds a new job id from the time, so you can click it again.

A delayed job's time is when it becomes _eligible_. Worker availability still decides when it starts.

Point `delaycasts` and `delaysteps` at your Redis or PostgreSQL deployment before deploying the flow.

## `job_scheduler_lifecycle.json`

One Job Scheduler from start to end on the `schedulercasts` queue. A worker is attached, and its debug node shows each delivery. Click the Inject nodes in this order.

- `scheduler: upsert every 2 s, version 1` creates the scheduler `lifecycle-heartbeat`. The first job runs at once. A new job follows every two seconds with the data `version 1`.
- `scheduler: upsert same id, version 2` upserts the same id with new template data. The deliveries change to `version 2`. The scheduler stays single, and BullMQ replaces the waiting job.
- `scheduler: upsert with limit 2` creates the scheduler `lifecycle-limited` with `msg.repeat.limit`. It delivers two jobs and stops.
- `scheduler: getJobScheduler (iterationCount)` reads `lifecycle-limited`. After two deliveries, `iterationCount` is `2`.
- `scheduler: removeJobScheduler (stop heartbeat)` removes `lifecycle-heartbeat` and its next delayed job. A job that a worker already started still finishes, and a job already waiting (for example on a paused queue) still runs. On PostgreSQL, a heartbeat that starts at the same moment as the removal can still queue one more job. No new job follows after that.
- `scheduler: removeJobScheduler (limited, before a rerun)` removes `lifecycle-limited`. Click it before you run the walkthrough again. Without it, the stored `iterationCount` of `lifecycle-limited` keeps its old value.

A Job Scheduler outlives a redeploy. Remove the schedulers when you finish.

Point `schedulercasts` at your Redis or PostgreSQL deployment before deploying the flow.
