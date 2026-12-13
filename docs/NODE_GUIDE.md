# Node Guide

## `bullmq-queue-server`

Configures queue name, backend, connection, credentials, and TLS.

The dialog has three tabs. Every setting is on one tab. The dialog opens on the first tab. A red dot on a tab label shows that the tab holds a setting that is not valid.

- **Connection**: Queue (the queue name), Backend, and the connection. For Redis, Deployment, then Host and Port (standalone), Cluster Nodes, or Sentinels and Master. For PostgreSQL, Host, Port, and Database Name.
- **Security**: Username, Password, and TLS. Verify TLS, TLS Server Name, CA, Client Cert, and Client Key show when TLS is on. Sentinel User, Sentinel Pass, and Sentinel TLS show for Redis Sentinel only.
- **Advanced**: the Redis Database number and Prefix, the PostgreSQL Schema, Pool Max, and Migrations, Completed and Failed (auto-removal), and Telemetry (Service Name and Metrics).

The tabs change the layout only. The saved properties are the same.

An environment variable can set TLS, Verify TLS, Sentinel TLS, Migrations, Telemetry, or Metrics. Write the value as `${NAME}` or `$(NAME)`. The dialog cannot know the value, so it shows an undetermined checkbox. The rows that depend on a box stay visible while it is undetermined. The dialog keeps the reference when you save. If you click the box, the reference is replaced by true or false.

`backend` selects where BullMQ stores the queue. Absent or blank means `redis`, so a flow saved before the field existed keeps working unchanged.

- `redis`: the deployment modes, key prefix, and Redis database number below.
- `postgres`: `database`, `schema`, `max` (pool size), and `migrate` instead. Needs the optional peer dependency `pg` installed. See [CONNECTIONS.md](CONNECTIONS.md#postgresql).

Deployment modes (Redis only; hidden for `postgres`):

- `single`: standalone Redis.
- `cluster`: Redis Cluster and AWS MemoryDB.
- `sentinel`: Redis Sentinel.

Redis only. Cluster and MemoryDB prefixes must contain a Redis hash tag. `{bull}` is the default. Independent queues may use different tags — `{orders}`, `{emails}` — to spread load across cluster nodes. Prefixes in one `bullmq flow` tree or bulk flow batch must contain the same hash tag so their atomic Redis operations stay in one slot. Each worker must use the exact prefix assigned to its queue in the flow.

`removeOnComplete` and `removeOnFail` set queue-level auto-removal as BullMQ `defaultJobOptions`, keeping that many of the newest jobs in each state. New config nodes default to keeping 1000 completed and 5000 failed jobs. A blank field keeps every job, which is BullMQ's own default and grows the backing store without bound.

For `bullmq cmd`, `msg.jobopts` overrides these defaults. For `bullmq flow`, the defaults apply to every queue named in the flow tree; `msg.flowopts.queuesOptions[queueName].defaultJobOptions` overrides the config for one queue, and the job's own `opts` has final precedence.

Optional OpenTelemetry fields `telemetry`, `telemetryServiceName`, and `telemetryMetrics` are off/blank by default; see [docs/TELEMETRY.md](TELEMETRY.md).

## `bullmq cmd`

Input node for producer and administration commands.

Input:

- `msg.cmd`: command name. Defaults to `add`.
- `msg.payload`: job data for `add` when `msg.jobData` is not supplied, or command input where documented.
- `msg.jobData`: full BullMQ job data when supplied.
- `msg.jobName`: BullMQ job name. Defaults to `default`.
- `msg.jobopts`: BullMQ job options.
- `msg.jobopts.deduplication`: deduplication options `id`, `ttl`, `extend`, `replace` and `reschedule`. `reschedule` acts only while the existing job is delayed, and `replace: true` overrides it. See [docs/COMMANDS.md](COMMANDS.md#deduplication) for the options and a debounce example.

`add` and `addBulk` reject repeat options. Use the native Job Scheduler commands and fields documented in [docs/COMMANDS.md](COMMANDS.md).

Output:

- successful result in `msg.payload`;
- errors go to `done(err)` or `node.error(err, msg)`.

BullMQ v6 removed the `paused` job state: `getJobState` never returns `"paused"` (a paused queue's jobs report `"waiting"`), and `getJobCounts` no longer has a `paused` key. Use `isPaused` to check the queue itself.

## `bullmq run`

Worker node with no input and one output.

Output message:

- `msg.payload`: `job.data.payload` when present, otherwise full `job.data`;
- `msg.job`: serialized job metadata;
- `msg.bull`: queue and job context.

Completion modes:

- `immediate`: complete after sending the message.
- `manual`: wait for downstream `bullmq job` acknowledgement. Fails the job after the ack timeout; set the timeout to `0` to wait indefinitely.

The dialog has two tabs. **General** has Name, Queue, Completion, Ack Timeout (manual completion only), and Concurrency. **Advanced** has Max Started Attempts, Limiter Max, and Limiter Duration. The dialog opens on the first tab. A red dot on a tab label shows that the tab holds a setting that is not valid.

Concurrency and Max Started Attempts must be positive integers. Max Started Attempts defaults to 100 and bounds reprocessing loops from transitions that do not increment `attemptsMade`, including `moveToWait` and `moveToDelayed`. BullMQ fails the job unrecoverably before its processor runs for the 101st time. The optional limiter maximum and duration must either both be blank or both be positive integers.

## `bullmq job`

Acts on manual-mode active jobs. Actions can be configured or supplied in `msg.cmd`.

Terminal actions:

- `complete`
- `fail`
- `failUnrecoverable`
- `rateLimit`

Non-terminal actions:

- `progress`
- `removeDeduplicationKey`
- `getChildrenValues`
- `getFailedChildrenValues`
- `removeUnprocessedChildren`
- `updateData`: replaces the job's stored data with `msg.jobData`, falling back to `msg.payload`. The new data survives a retry, so it is how a flow records which step a job reached.

Step and retry transitions. Each hands the job's lock token back to BullMQ, so the job leaves the active state without counting a failed attempt, and the flow's acknowledgement is settled for it:

- `moveToWait`: requeues the job to be picked up again. This is BullMQ's manual-retry pattern.
- `moveToDelayed`: delays the job by `msg.delay` milliseconds and resumes it later. Requires `msg.delay`.

In manual mode, an active job that nothing settles before Ack Timeout fails the current attempt. BullMQ delivers the job again only if it has attempts left (see `attempts` and Max Started Attempts), so make the external writes of the flow safe to repeat. A job that stays active without a lock renewal is stalled, and BullMQ can start it again. Max Started Attempts stops a job that starts too many times. Send `moveToWait` to run the job again now, or `moveToDelayed` with `msg.delay` to run it again later. Guide: [BullMQ stalled jobs](https://docs.bullmq.io/guide/workers/stalled-jobs).

```js
msg.cmd = "moveToDelayed";
msg.delay = 60000; // run again in 1 minute
return msg;
```

Together with `updateData` these implement BullMQ's process-step-jobs pattern: record the step, then requeue or delay the job, and resume at that step on its next activation. The lock token these need never appears in a Node-RED message.

Cancellation actions (BullMQ v6 cooperative cancellation):

- `cancelJob`: cancels the active job identified by `msg.bull.ackId`. Reason comes from `msg.reason`, default `"BullMQ job cancelled"`. Outputs `true`. If BullMQ reports the job as no longer cancellable, the node raises an error naming the job id instead of sending a message.
- `cancelAllJobs`: cancels every active manual-mode job on the `bullmq run` node that owns `msg.bull.ackId`. Same `msg.reason` default. Always outputs `true`.

Both actions are acknowledgement-scoped: like every `bullmq job` action, they act on the job behind `msg.bull.ackId`, so they only work for manual-completion jobs that have not yet settled (completed, failed, or timed out). Cancelling aborts the worker's per-job signal, which fails the pending acknowledgement; BullMQ then applies the queue's normal attempts/backoff retry policy to the job. Cancellation does not itself complete or remove the job.

## `bullmq events`

QueueEvents source node. An empty event filter subscribes to: `active`, `added`, `cleaned`, `completed`, `deduplicated`, `delayed`, `drained`, `duplicated`, `failed`, `paused`, `progress`, `removed`, `resumed`, `retries-exhausted`, `stalled`, `waiting`, and `waiting-children`.

`retries-exhausted` is new in 2.0.0. A flow already deployed with an empty event filter now receives this extra event type without any config change.

Output:

- `msg.topic`: event name;
- `msg.payload`: BullMQ event payload;
- `msg.bull`: queue, event, and event id metadata.

## `bullmq flow`

Adds a BullMQ FlowProducer tree.

Input:

- `msg.payload`: a BullMQ flow tree, or an array of flow trees;
- `msg.flowopts`: optional FlowProducer options, for a single tree.

An array uses `FlowProducer.addBulk`, which atomically creates multiple independent root trees: every tree is added or none is. Use one flow tree when jobs are related by parent/child dependencies, even when that tree spans queues. `msg.flowopts` does not apply to an array, because `addBulk` takes no options argument; queue-level auto-removal is stamped onto each job's own `opts` instead, where anything the tree already sets wins. On Redis Cluster, omit each flow job's `prefix` to use the flow node's prefix throughout. If prefixes are set per job, they must contain the same hash tag, and each worker must use its queue's exact prefix. An empty array is an error.

### When a child fails

By default, a failed child keeps the parent in the waiting-children state. Set one option in the `opts` of the child to change this:

- `failParentOnFailure: true`: the parent fails too. A worker of the parent queue must process the parent to record the failure, so a paused parent queue delays it. See [fail parent](https://docs.bullmq.io/guide/flows/fail-parent).
- `ignoreDependencyOnFailure: true`: the parent runs when the other children are done. BullMQ keeps the failure of the child. See [ignore dependency](https://docs.bullmq.io/guide/flows/ignore-dependency).
- `removeDependencyOnFailure: true`: the parent runs when the other children are done. BullMQ removes only the dependency. The failed child stays in its queue under its retention options. See [remove dependency](https://docs.bullmq.io/guide/flows/remove-dependency).

Do not use `clean` or a Keep Failed count on a queue that holds flow jobs. BullMQ can then delete a parent, run it without a child's result, or leave it waiting for ever. Use one of the three options above to control what a failed child does.

```js
msg.payload = {
  name: "parent-report",
  queueName: "reports",
  data: { payload: "parent" },
  children: [
    {
      name: "child-report",
      queueName: "reports",
      data: { payload: "child" },
      opts: { failParentOnFailure: true },
    },
  ],
};
return msg;
```

A child job in the tree that does not set `opts.jobId` gets a UUID as its job id (BullMQ v6 no longer assigns incremental numeric ids). Set `opts.jobId` on a child explicitly if the flow depends on a stable or predictable id.
