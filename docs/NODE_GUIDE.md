# Node Guide

## `bullmq-queue-server`

This node configures the queue name, the backend, the connection, the credentials, and TLS.

The dialog has three tabs. Every setting is on one tab. The dialog opens on the first tab. A red dot on a tab label shows that the tab holds a setting that is not valid.

- **Connection**: Queue (the queue name), Backend, and the connection. For Redis, Deployment, then Host and Port (standalone), Cluster Nodes, or Sentinels and Master. For PostgreSQL, Host, Port, and Database Name.
- **Security**: Username, Password, and TLS. Verify TLS, TLS Server Name, CA, Client Cert, and Client Key show when TLS is on. Sentinel User, Sentinel Pass, and Sentinel TLS show for Redis Sentinel only.
- **Advanced**: the Redis Database number and Prefix, the PostgreSQL Schema, Pool Max, and Migrations, Completed and Failed (auto-removal), and Telemetry (Service Name and Metrics).

The tabs change the layout only. The saved properties are the same.

An environment variable can set TLS, Verify TLS, Sentinel TLS, Migrations, Telemetry, or Metrics. Write the value as `${NAME}` or `$(NAME)`. The dialog cannot know the value, so it shows an undetermined checkbox. The rows that depend on a box stay visible while it is undetermined. The dialog keeps the reference when you save. If you click the box, the dialog replaces the reference with true or false.

`backend` selects where BullMQ stores the queue. An absent or blank `backend` means `redis`. A flow that you saved before the field existed works unchanged.

- `redis`: the deployment modes, key prefix, and Redis database number below.
- `postgres`: `database`, `schema`, `max` (pool size), and `migrate` instead. The package installs the `pg` driver. See [CONNECTIONS.md](CONNECTIONS.md#postgresql).

Deployment modes (Redis only; hidden for `postgres`):

- `single`: standalone Redis.
- `cluster`: Redis Cluster and AWS MemoryDB.
- `sentinel`: Redis Sentinel.

Redis only. Cluster and MemoryDB prefixes must contain a Redis hash tag. `{bull}` is the default. Independent queues can use different tags to spread the load across cluster nodes. Examples are `{orders}` and `{emails}`. Prefixes in one `bullmq flow` tree or bulk flow batch must contain the same hash tag. Then their atomic Redis operations stay in one slot. Each worker must use the exact prefix of its queue in the flow.

`removeOnComplete` and `removeOnFail` set auto-removal for the queue as BullMQ `defaultJobOptions`. Each keeps that many of the newest jobs in each state. A new config node keeps 1000 completed jobs and 5000 failed jobs by default. A blank field keeps every job. This is the BullMQ default. It grows the backing store without limit.

For `bullmq cmd`, `msg.jobopts` overrides these defaults. For `bullmq flow`, the defaults apply to every queue named in the flow tree. `msg.flowopts.queuesOptions[queueName].defaultJobOptions` overrides the config for one queue. The job's own `opts` has final precedence.

The optional OpenTelemetry fields `telemetry`, `telemetryServiceName`, and `telemetryMetrics` are off or blank by default. See [docs/TELEMETRY.md](TELEMETRY.md).

## `bullmq cmd`

Input node for producer and administration commands.

Input:

- `msg.cmd`: command name. Defaults to `add`.
- `msg.payload`: job data for `add` when you do not set `msg.jobData`, or command input where documented.
- `msg.jobData`: full BullMQ job data when you set it.
- `msg.jobName`: BullMQ job name. Defaults to `default`.
- `msg.jobopts`: BullMQ job options.
- `msg.jobopts.deduplication`: deduplication options `id`, `ttl`, `extend`, `replace` and `reschedule`. `reschedule` acts only while the existing job is delayed, and `replace: true` overrides it. See [docs/COMMANDS.md](COMMANDS.md#deduplication) for the options and a debounce example.

`add` and `addBulk` reject repeat options. Use the native Job Scheduler commands and fields documented in [docs/COMMANDS.md](COMMANDS.md).

Output:

- A successful result goes to `msg.payload`.
- Errors go to `done(err)` or `node.error(err, msg)`.

BullMQ v6 removed the `paused` job state. `getJobState` never returns `"paused"`. The jobs of a paused queue report `"waiting"`. `getJobCounts` no longer has a `paused` key. Use `isPaused` to check the queue itself.

## `bullmq run`

Worker node with no input and one output.

Output message:

- `msg.payload`: `job.data.payload` when present, otherwise full `job.data`
- `msg.job`: serialized job metadata
- `msg.bull`: queue and job context

Completion modes:

- `immediate`: complete after the node sends the message.
- `manual`: wait for the acknowledgement of a downstream `bullmq job` node. The node fails the job after the ack timeout. Set the timeout to `0` to wait without a limit.

The dialog has two tabs. **General** has Name, Queue, Completion, Ack Timeout (manual completion only), and Concurrency. **Advanced** has Max Started Attempts, Limiter Max, and Limiter Duration. The dialog opens on the first tab. A red dot on a tab label shows that the tab holds a setting that is not valid.

Concurrency and Max Started Attempts must be positive integers. The default of Max Started Attempts is 100. It limits loops of repeated processing that come from transitions that do not increment `attemptsMade`. Examples are `moveToWait` and `moveToDelayed`. BullMQ fails the job unrecoverably before its processor runs for the 101st time. The optional limiter maximum and duration must either both be blank or both be positive integers.

## `bullmq job`

This node acts on active jobs in manual mode. You can configure the action or set it in `msg.cmd`.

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
- `updateData`: replaces the stored data of the job with `msg.jobData`. If `msg.jobData` is not set, it uses `msg.payload`. The new data stays after a retry. A flow uses it to record which step a job reached.

Step and retry transitions. Each transition returns the lock token of the job to BullMQ. The job then leaves the active state and BullMQ does not count a failed attempt. The `bullmq job` node also settles the acknowledgement of the flow for the job. These are the transitions:

- `moveToWait`: adds the job to the queue again so that a worker can take it. This is the BullMQ manual-retry pattern.
- `moveToDelayed`: delays the job by `msg.delay` milliseconds and runs it again later. This action needs `msg.delay`.

In manual mode, if nothing settles an active job before the Ack Timeout, the current attempt fails. The maximum Ack Timeout is 2147483647 ms (about 24.8 days). Use `0` for no limit. BullMQ delivers the job again only if it has attempts left (see `attempts` and Max Started Attempts). Make the external writes of the flow safe to repeat. A job that stays active without a lock renewal is stalled. BullMQ can start a stalled job again. Max Started Attempts stops a job that starts too many times.

Send `moveToWait` to run the job again now. Send `moveToDelayed` with `msg.delay` to run it again later. While `moveToWait`, `moveToDelayed`, or `rateLimit` waits for the backend, every other action on the same acknowledgement fails. If the worker loses the lock of the job, the acknowledgement fails and later actions on it fail too. Another worker can then run the job again. Guide: [BullMQ stalled jobs](https://docs.bullmq.io/guide/workers/stalled-jobs).

```js
msg.cmd = "moveToDelayed";
msg.delay = 60000; // run again in 1 minute
return msg;
```

Together with `updateData`, these actions implement the BullMQ process-step-jobs pattern. Record the step. Then add the job to the queue again, or delay it. On the next activation, the flow must read the saved step and route the job to it. A Node-RED message never contains the lock token that these actions need.

Cancellation actions (BullMQ v6 cooperative cancellation):

- `cancelJob`: cancels the active job identified by `msg.bull.ackId`. The reason comes from `msg.reason`. The default is `"BullMQ job cancelled"`. The output is `true`. If BullMQ reports that the job is no longer cancellable, the node raises an error with the job id and sends no message.
- `cancelAllJobs`: cancels every active manual-mode job on the `bullmq run` node that owns `msg.bull.ackId`. The `msg.reason` default is the same. The output is always `true`.

Both actions work on the acknowledgement. They work only for manual-completion jobs that have not settled (completed, failed, or timed out). `cancelJob` acts on the job behind `msg.bull.ackId`. `cancelAllJobs` uses `msg.bull.ackId` to find the worker. It cancels all active jobs on that worker.

A cancel aborts the per-job signal of the worker. The abort listener of the package then fails the pending acknowledgement. BullMQ then applies the normal attempts and backoff retry policy of the queue to the job. A cancel does not complete or remove the job.

## `bullmq events`

QueueEvents source node. An empty event filter subscribes to: `active`, `added`, `cleaned`, `completed`, `deduplicated`, `delayed`, `drained`, `duplicated`, `failed`, `paused`, `progress`, `removed`, `resumed`, `retries-exhausted`, `stalled`, `waiting`, and `waiting-children`.

`retries-exhausted` is new in 2.0.0. A flow already deployed with an empty event filter now receives this extra event type without any config change.

Output:

- `msg.topic`: event name
- `msg.payload`: BullMQ event payload. The `drained` event has no payload.
- `msg.bull`: queue, event, and event id metadata

## `bullmq flow`

This node adds a BullMQ FlowProducer tree.

Input:

- `msg.payload`: a BullMQ flow tree, or an array of flow trees
- `msg.flowopts`: optional FlowProducer options, for a single tree

An array uses `FlowProducer.addBulk`. This method atomically creates multiple independent root trees, so it adds every tree or none. Use one flow tree when jobs have parent and child dependencies, even when that tree spans queues. `msg.flowopts` does not apply to an array, because `addBulk` takes no options argument. The node copies the auto-removal defaults of the queue into the `opts` of each root and child job instead. A value that is already in the `opts` of a job wins for that field, including `0` and `false`. A blank config field gives no default. For one tree, the order for each retention field is the config default, then `msg.flowopts.queuesOptions[queueName].defaultJobOptions`, then the `opts` of the job. For `bullmq cmd` `add`, `msg.jobopts` takes precedence.

On Redis Cluster, omit the `prefix` of each flow job to use the prefix of the flow node throughout. If you set a prefix on any job, every effective prefix in the tree must contain the same hash tag. This includes the prefix of the flow node. Each worker must use the exact prefix of its queue. An empty array is an error.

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

A child job in the tree that does not set `opts.jobId` gets a UUID as its job id. BullMQ v6 no longer assigns incremental numeric ids. If the flow depends on a stable or predictable id, set `opts.jobId` on the child.

## Performance Tips

In a local test with 20 000 jobs, this package used about 1.4 % of the non-idle time in the V8 CPU profile of Node-RED. These settings can affect throughput:

- **Concurrency**: Increase **Concurrency** on `bullmq run` in steps. After each change, measure how many jobs the worker completes each second. A global concurrency or rate limit on the queue can also limit throughput.
- **Payload size**: Keep job data small. BullMQ stores and reads the full data for each job. Put large data in a file or a database. Put only the reference to the data in the job.
- **Output wires**: Connect each output to one node where possible. Node-RED copies the message for each additional wire.
