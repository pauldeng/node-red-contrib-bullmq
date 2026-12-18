# Architecture

The package has a single Node-RED module entry point. It splits the BullMQ behavior into focused CommonJS helpers.

## Entry Point

`bull-queue.js` registers:

- `bullmq-queue-server`
- `bullmq cmd`
- `bullmq run`
- `bullmq job`
- `bullmq events`
- `bullmq flow`

The runtime does only the Node-RED lifecycle work. It creates nodes, connects input handlers, sets the status, and closes resources.

## Backends

BullMQ v6 reaches its datastore through `IQueueBackend`. This package selects one backend for each config node with `backend`. An absent or blank value means Redis. This matches a flow that the user saved before the field existed.

The backend choice is a factory argument on the BullMQ constructors. Its position differs for each class. `Queue(name, opts, factory)` and `QueueEvents(name, opts, factory)` take it third. `Worker(name, processor, opts, factory)` takes it fourth. `FlowProducer(opts, factory)` takes it **second**. Redis is the BullMQ default, so the Redis path passes no factory. The PostgreSQL path passes `createPostgresBackend`. The package does not use `setDefaultBackendFactory` on purpose. A default for the whole process makes two config nodes with different backends impossible.

The two backends differ in who owns the connections. The rest of this document describes this difference. On Redis, this package creates the ioredis connections and gives them to BullMQ. It holds a raw client for each owner. On PostgreSQL, BullMQ owns everything. This is a `pg` pool for each backend and a dedicated `LISTEN` client for Worker and QueueEvents. This package creates no connection. It tracks the owner with no connection value. It has no raw handle. BullMQ loads `pg` when it constructs the queue. A construction failure (for example an invalid schema name) therefore appears synchronously from the constructor. It does not appear through `waitUntilReady()`.

Three operations in the PostgreSQL adapter of BullMQ 6.7.15 throw `not implemented`. They are `trimEvents`, `removeDeprecatedPriorityKey`, and `paginate` outside the `:dependencies` and `:processed` keys of a flow. These nodes use none of them. `publishEvent` accepts `maxEvents` but ignores it, so PostgreSQL event rows are never trimmed. [CONNECTIONS.md](CONNECTIONS.md#what-postgresql-does-not-have) records this as a standing limitation. This package does not work around it.

## Connections

`bullmq-queue-server` owns the queue name and the connection config. On Redis it creates ioredis connections for each role:

- producer connections fail fast. They use `skipWaitingForReady: true` on the BullMQ owner and `maxRetriesPerRequest: 1` on the socket. Without the first, BullMQ awaits a connection-ready promise that never settles while Redis is unreachable. A `bullmq cmd` command then hangs and does not give an error, and the node never calls `done()`. The offline queue stays enabled on purpose. It buffers the Redis commands that a producer issues in the short connection window after a deploy.
- worker and event connections use `maxRetriesPerRequest: null` and keep the offline queue. A consumer must wait for the connection to return and must not fail.
- every role reconnects with exponential backoff between 1s and 20s. This includes the Cluster and Sentinel discovery retries.
- QueueEvents uses a dedicated connection.
- Cluster and MemoryDB use `{bull}` by default as the BullMQ prefix.

None of the above applies to PostgreSQL. Readiness, retry, and offline-queue behavior are ioredis concepts. The PostgreSQL path never reads `skipWaitingForReady`, and it has no prefix. A PostgreSQL config node has the pool size, the schema, and the migration switch. [CONNECTIONS.md](CONNECTIONS.md#postgresql) describes them.

The package tracks each BullMQ owner (`Queue`, `Worker`, `QueueEvents`, or `FlowProducer`) with its owned ioredis connection. On PostgreSQL it tracks the owner with no connection. A runtime node releases its pair on redeploy. The shutdown of the config node closes independent pairs concurrently. See Shutdown below for how each owner and connection pair closes.

The consuming runtime node (`bullmq run`, `bullmq events`, `bullmq flow`) reports connection and resource errors on its status. The config node owns the shared queue and its producer connection. Each `bullmq cmd` shows that shared queue's backend (`Queue.getBackend()`, BullMQ's `IQueueBackend`) on its visible status. It does not read the producer connection directly. The config node reports the Queue errors.

The package reads secrets only from Node-RED credentials.

The package attaches the queue retention defaults directly to `Queue`. For a single tree, `bullmq flow` builds BullMQ `queuesOptions` for every queue name. The same defaults then also reach `FlowProducer`. For a bulk array, the BullMQ API accepts no options argument. In this case the node writes the defaults onto the `opts` of each job. Both paths keep the overrides at job level.

## Shutdown

To close an owner and connection pair, `bull-queue.js` uses a budget. It chooses the budget from the resource ownership that the `resources` map of the config node records:

- A Redis owner with a ready companion ioredis connection gets `GRACEFUL_CLOSE_MS` (10 seconds). `Worker.close()` waits for in-flight jobs. If the close is cut off, a running job goes to the stalled checker. The stalled checker runs it again and can fail it later because it exceeds `maxStalledCount`.
- A Redis owner whose companion connection is not ready gets `CLOSE_GRACE_MS` (1 second). The Redis force-disconnect fallback follows.
- A PostgreSQL owner has no companion connection because BullMQ owns its pool. It gets `POSTGRES_CLOSE_MS` (11 seconds). The code derives this value as `POSTGRES_CONNECTION_TIMEOUT_MS` plus one second of scheduling margin. `POSTGRES_CONNECTION_TIMEOUT_MS` is the 10-second `connectionTimeoutMillis` that this package fixes in `lib/connections.js`. If the timeout increases, the budget does not become too short. PostgreSQL exposes no raw client that this package can force closed safely. Node-RED must therefore await the pg timeout before it reports that the close is complete.

Pairs close concurrently. These budgets therefore limit one resource and do not add across all resources. The budgets also do not use the shared `backendStatus` of the config node. That status belongs to the shared `Queue`. A config node that serves only a `bullmq run` node might not advance it.

Inside that budget, the steps are:

1. The graceful close of the BullMQ owner (`Queue.close()`, `Worker.close()`, `QueueEvents.close()`, or `FlowProducer.close()`). This step alone succeeds if the datastore is reachable.
   - `QueueEvents.close()` first calls `disconnect()` to interrupt the blocking read. On Redis that call can wait for connection readiness. It can stay pending against an unreachable server.
   - The underlying `RedisConnection.close()` handles a connection that is still initializing directly. A cold producer can therefore close while its `add` is still pending.
2. If the graceful close times out, force-disconnect and stop the Worker lock-renewal and stalled-check timers (`forceDisconnect`). On Redis with ioredis 6.1.1, `Worker.close()` also stops the timers itself after the raw disconnect lets it continue. The package keeps its own stop for a Worker whose `close()` the budget cut off. Today this is a PostgreSQL Worker with a stalled query on an established session.

Step 2 is different for each backend:

- **Redis**: force-disconnect the raw ioredis clients of the backend (`connection._client` and `blockingConnection._client`). Do this behind an `IQueueBackend` capability check (`typeof resource.getBackend === "function"`). This escalation is tied to the exact BullMQ 6.7.15 pin on purpose. Its public `disconnect()` awaits the same never-ready connection promise as `close()`. A call to it uses a second grace period and does not improve the shutdown. Evaluate the fallback again each time the BullMQ pin changes.
- **PostgreSQL**: no raw-force branch. Against a server that accepts the connection and gives no reply, `PostgresConnection.close()` settles when its configured 10-second connection timeout expires. The 11-second PostgreSQL budget awaits that promise. It does not return while its socket is still active. The Worker owns its lock-renewal and stalled-check timers. Both backends use the same cleanup path for them.

A raw ioredis connection (not a BullMQ owner) closes in one of two ways. If the client is ready, the package calls `quit()` within the time limit. It force-disconnects only if `quit()` does not settle. If the client is not ready, the package force-disconnects at once. Every step is best-effort. An error in one step does not stop the next steps. This prevents a hang of the Node-RED shutdown and redeploy when the datastore is unreachable.

## Commands

`lib/commands.js` maps `msg.cmd` to explicit BullMQ v6 calls. It does not expose arbitrary method names or compatibility aliases.

## Schedulers

`lib/scheduler.js` serializes Job Scheduler metadata and requires an exact `msg.schedulerId`. To create a scheduler, use the native `msg.repeat` and `msg.template` inputs.

## Workers And Acknowledgement

`bullmq run` creates a BullMQ Worker.

- Immediate mode sends a Node-RED message and completes the job immediately.
- Manual mode creates an opaque `msg.bull.ackId` and waits for a downstream `bullmq job` node.
- Every worker sets `maxStartedAttempts` to 100 by default. This prevents repeated non-failing transitions from reactivating one job forever.

The in-process acknowledgement registry (`lib/acknowledgements.js`) stores live jobs and promise settlement functions. Each entry removes itself when it settles (complete, fail, timeout, or run-node close). The registry therefore does not accumulate finished jobs. The package never sends lock tokens in messages.

### Cancellation

`bullmq run` builds its processor with three arguments (`async (job, token, signal) => …`). This tells BullMQ to track an `AbortController` for each job that it runs, in immediate mode and in manual mode. The `cancelJob` and `cancelAllJobs` actions of `bullmq job` call `worker.cancelJob()` and `worker.cancelAllJobs()`. These calls abort the signal of that job. `lib/acknowledgements.js` listens for the abort and fails the pending acknowledgement. The `await acknowledgement.entry.wait()` of the worker then rejects, and the job fails. BullMQ then applies the normal attempts and backoff retry policy of the queue. A cancellation fails only the current attempt. It does not remove the job.

Both actions require the acknowledgement for `msg.bull.ackId`. They therefore reach only manual-mode jobs that have not settled.

## Events And Flows

`bullmq events` wraps QueueEvents. It emits event messages with `msg.topic`, `msg.payload`, and `msg.bull` metadata.

`bullmq flow` wraps FlowProducer. It serializes the parent and child tree that FlowProducer returns. For `addBulk`, it serializes the array of trees.

## Complexity decisions

The measurements in this section cover loops in this package. The cost of BullMQ, ioredis and pg is out of scope.

- `AcknowledgementRegistry.rejectByRunNode` scans the open acknowledgements. It runs once when a run node closes. On Node.js 26, a scan took 0.11 ms for 1 000 entries and 1.1 ms for 10 000. The registry has no index by run node ID. If you add one, update it when the registry adds or removes an entry.
- `dispatchStopAndRemoveAllJobs` calls `removeJobScheduler` for each scheduler, one at a time, in list order. A Redis 8.12.2 loopback test removed 100 schedulers in 42 ms and 1 000 schedulers in 438 ms. The measurements cover Redis only. The command is one admin action. With parallel removal, schedulers can disappear in a different order, and other removals can continue after one fails. The connection can also have many removal commands in progress at the same time.
- The registry generates the acknowledgement ID with `crypto.randomUUID()`. The `bullmq job` node uses the ID to find the registry entry. The entry holds the BullMQ lock token, so the ID must not be easy to guess. `Math.random()` is not a secure random source. The docs treat the ID as opaque, and no code reads its parts.
- The `bullmq events` node parses its event filter when it starts. The parse time increases in proportion to the length of the filter text. The default filter has 17 event names.
- `serializeFlowJob` time increases in proportion to the number of jobs in the flow tree. The recursion depth equals the depth of the tree. A flow tree is not deep in practice.
- `withFlowJobDefaults` merges the retention defaults once for each queue name, not once for each job.
