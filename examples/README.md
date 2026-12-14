# Examples

To import a file, use **Import > Clipboard** in the Node-RED editor.

## `example_flow.json`

This is an end-to-end BullMQ v6 flow for the `basecasts` queue. It has a native Job Scheduler pattern. It also has basic event, manual acknowledgement and flow examples.

## `bullmq_features.json`

These small BullMQ feature examples all use one local Redis queue config named `bullmq-features`.

- Delay: `delay: send later` sets `msg.jobopts.delay = 10000`.
- Delay batch: `delay: series of one-off jobs` sends `addBulk` jobs with increasing delays.
- Date-time batch: `delay: series at exact date-times` converts explicit ISO-8601 timestamps to delays. Replace the sample 2030 timestamps before you run it.
- Priority: `priority: high priority` sets `msg.jobopts.priority = 1`.
- Deduplication: `dedupe: same job once` sets `msg.jobopts.deduplication.id` from `msg.payload`.
- Rate limit: `rate limit: 2 per second` sends `msg.cmd = "setGlobalRateLimit"` with `{ "max": 2, "duration": 1000 }`.
- Scheduler: `scheduler: every minute` uses `upsertJobScheduler` with `msg.repeat.pattern`.
- Events: the `bullmq events` node emits the events completed, failed, delayed, deduplicated, duplicated and progress.
- Manual acknowledgement: `manual ack worker` sends a job to the progress and complete actions of the `bullmq job` node.
- Cancel: `cancel: stop running job` shows BullMQ v6 cooperative cancellation. It uses its own `bullmq-cancel` queue and its own manual-mode worker. It is separate from the manual ack example on purpose. If a `cancelJob` node shared that worker, it would cancel the job that the acknowledgement example completes.
- Metrics: `metrics: exportPrometheusMetrics` sends `msg.cmd = "exportPrometheusMetrics"` and returns a string in the Prometheus format.
- Flow: `flow: parent plus child` sends a parent/child tree to `bullmq flow`.

Before you deploy the flow, configure `bullmq-features` for your Redis deployment.

## `postgres_backend.json`

This is the same add and run flow on the PostgreSQL backend for the `pgcasts` queue. It shows what changes when the backend changes. Only the queue config node changes.

- The config node sets `backend` to `postgres`. It also sets `database`, `username`, `schema`, `max` and `migrate`. It leaves the Redis-only fields empty (`deployment`, `db`, `clusterNodes`, `sentinels`, `prefix`). Then you can change the selector back to Redis without cleanup.
- `add order job` and `handle order` use the same `msg.cmd`, job options and worker message shape as the Redis examples. No producer or worker flow is specific to a backend.
- The `pg` driver is installed with the package. You do not install it separately.
- Before you deploy the flow, set the password on the config node. A shipped flow has no credential.

## `scheduled_notifications.json`

This flow adds a series of user notifications to the `notifycasts` queue. It also delivers each notification to a worker. Both parts share one queue and one worker.

- `notify: schedule user series` builds one delayed job for each notification from a schedule for each user. The schedule has explicit ISO-8601 instants. The node adds the whole series with one `addBulk`. BullMQ uses a delay in milliseconds, not an absolute time. The node converts each instant to a delay when it adds the job. An instant in the past becomes a delay of `0`, and BullMQ delivers it immediately. To use your own schedule, send it as `msg.payload` in the same shape. The built-in sample dates are placeholders.
- Each job has a `jobId` made from the user, the notification type and the scheduled instant. If you send the same schedule again, it cannot book a notification twice. The `jobId` uses the instant as epoch milliseconds and joins the parts with `-`. BullMQ rejects a custom job id that contains `:`.
- `notify: cron daily digest` sends `upsertJobScheduler` with a six-field cron `msg.repeat.pattern` and `msg.repeat.tz`. The first field of the pattern is seconds. The notification is in `msg.template.data`, so each generated job has it.
- `notify: remove cron digest` sends `removeJobScheduler`. A Job Scheduler continues after a redeploy, so an example that creates one needs a way to remove it.
- `notification worker` is an immediate-mode `bullmq run` node; `deliver notification` reads the notification from `msg.payload.message` and sets `msg.topic` to `userId/type`.

The time of a delayed job is when the job becomes _eligible_. It is not a guaranteed start time. Worker availability and concurrency decide when the job runs.

Before you deploy the flow, configure `notifycasts` for your Redis or PostgreSQL deployment.

## `repeatable_jobs.json`

These are native BullMQ v6 Job Scheduler commands for the `basecasts` queue.

- `scheduler: upsert basecasts job` sends `upsertJobScheduler` with `msg.schedulerId`, `msg.repeat.pattern`, `msg.repeat.tz`, and `msg.template`.
- `scheduler: upsert with timezone` shows an IANA timezone in `msg.repeat.tz`.
- Two cron patterns to try: `*/10 * * * * *` and `0 30 9 * * 1-5`. The first pattern runs every 10 seconds. The second pattern runs at 09:30:00 on weekdays. A time is a schedule, not a guarantee. BullMQ adds the next job when the current job starts, so a busy worker can skip slots. BullMQ reads patterns with [cron-parser](https://github.com/harrisiirak/cron-parser). The [nodecron tester](https://www.nodecron.com/cron-tester.html) shows a 6-field expression in plain English. A 6-field pattern starts with an optional seconds field. Quartz day numbers are different, because Sunday is `1` in Quartz. Use `MON-FRI` instead of numbers. For more information, see [BullMQ repeat strategies](https://docs.bullmq.io/guide/job-schedulers/repeat-strategies).
- `scheduler: getJobSchedulers` lists Job Schedulers.
- `scheduler: getJobSchedulersCount` counts Job Schedulers.
- `scheduler: getJobScheduler` reads the exact scheduler id from `msg.payload` into `msg.schedulerId`.
- `scheduler: removeJobScheduler` removes that exact scheduler id.
- `scheduler: repeat.<field>` shows one supported `msg.repeat` field in each node. The fields are `pattern`, `every`, `tz`, `startDate`, `endDate`, `limit`, `immediately` and `offset`. Each node upserts its own scheduler id, `example-<field>`. Set `pattern` or `every`, but not both. `startDate` has a sample 2030 date. Replace it before you run the flow. `endDate` is 30 days after you click the node.
- `scheduler: stopAndRemoveAllJobs` removes schedulers and cleans inactive jobs.

First, use the add inject. Then inspect the schedulers with the get, count and get-by-key nodes. To remove one scheduler, use the remove-by-key node. To remove all schedulers and inactive jobs, use stopAndRemoveAllJobs.

## `delayed_jobs.json`

This flow has delayed jobs on the `delaycasts` queue and a step job on the `delaysteps` queue. Each queue has its own worker. Click the Inject nodes from top to bottom.

- `delay: add job with delay` sends `add` with `msg.jobopts.delay` of ten minutes and the job id `delayed-report`.
- `delay: getJobState` shows the state `delayed`.
- `delay: getDelayed` lists the waiting delayed jobs.
- `delay: getDelayedCount` sends `getDelayedCount` without `msg.timestamp`. The reply in `msg.payload` is the number of all delayed jobs in the queue. It is `1` if `delayed-report` is the only delayed job, for example on a new queue. Other delayed jobs, such as `debounce-report` from the debounce steps, add to this count. If you set `msg.timestamp`, a job adds to the count only if it is due before that time.
- `delay: getDelayedCount before +5 minutes` sets `msg.timestamp` to five minutes from now. The command counts only the delayed jobs due strictly before that time. If you click this node less than five minutes after you add the job, the job is due after the time in `msg.timestamp`. The reply is then `0`.
- `delay: getDelayedCount before +20 minutes` sets `msg.timestamp` to 20 minutes from now. The reply is `1` if `delayed-report` is still delayed, that is, if you added it less than ten minutes ago.
- `delay: changeDelay to 5 minutes` sets a new delay with `msg.delay`.
- `delay: promoteJob (run now)` makes the job run at once. The `delay: worker` node sends the job to the debug node.
- `delay: add a second delayed job` adds the job `delayed-report-2`, so the next node has a job to promote.
- `delay: promoteJobs (run all now)` promotes every delayed job, and the worker runs them at once.
- `debounce: add job (5 minute delay)` adds the job `debounce-report` with `deduplication: { id, reschedule: true }` and a delay of five minutes.
- `debounce: add again (10 minute delay)` sends the same add with a delay of ten minutes. BullMQ does not create a second job. The first job keeps its id and data. Its delay changes to ten minutes. Each new add moves the run time again, so the job runs only after the adds stop. `reschedule` works only while the existing job is delayed. If you also set `replace: true`, BullMQ removes the existing delayed job. Then it adds the new job with its data and delay.
- `step: add order job` adds a job with `msg.jobData.step` set to `first`. The `step: manual worker` node runs in manual mode. It records `step: second` with `updateData`. Then it delays the job with `moveToDelayed` and `msg.delay`. BullMQ delivers the job again one second later. The second delivery completes the job. This is the process-step pattern in `docs/NODE_GUIDE.md`.

A job id must be new. BullMQ ignores an `add` if its job id still exists. Wait until the completed job is gone before you add `delayed-report` again. The two delay add nodes set `removeOnComplete`, so a finished job leaves the queue. The step add node builds a new job id from the time. You can click it again.

The time of a delayed job is when the job becomes _eligible_. Worker availability decides when the job starts.

Before you deploy the flow, configure `delaycasts` and `delaysteps` for your Redis or PostgreSQL deployment.

## `job_scheduler_lifecycle.json`

This flow shows one Job Scheduler from start to end on the `schedulercasts` queue. The flow has a worker. Its debug node shows each delivery. Click the Inject nodes in this order.

- `scheduler: upsert every 2 s, version 1` creates the scheduler `lifecycle-heartbeat`. The first job runs at once. A new job follows every two seconds with the data `version 1`.
- `scheduler: upsert same id, version 2` upserts the same id with new template data. The deliveries change to `version 2`. There is still one scheduler. BullMQ replaces the waiting job.
- `scheduler: upsert with limit 2` creates the scheduler `lifecycle-limited` with `msg.repeat.limit`. It delivers two jobs and stops.
- `scheduler: getJobScheduler (iterationCount)` reads `lifecycle-limited`. After two deliveries, `iterationCount` is `2`.
- `scheduler: removeJobScheduler (stop heartbeat)` removes `lifecycle-heartbeat` and its next delayed job. A job that a worker already started still finishes. A job that is already waiting still runs, for example on a paused queue. On PostgreSQL, a heartbeat that starts at the same moment as the removal can still queue one more job. No new job follows after that.
- `scheduler: removeJobScheduler (limited, before a rerun)` removes `lifecycle-limited`. Click it before you run the walkthrough again. If you do not, the stored `iterationCount` of `lifecycle-limited` keeps its old value.

A Job Scheduler continues after a redeploy. When you finish, remove the schedulers.

Before you deploy the flow, configure `schedulercasts` for your Redis or PostgreSQL deployment.
