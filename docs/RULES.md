# Rules

Hard constraints. Each one exists because breaking it breaks a released contract, loses jobs, or leaks a secret. Everything not listed here is a normal judgment call.

## Public Surface

- Register only the BullMQ v6 node types: `bullmq-queue-server`, `bullmq cmd`, `bullmq run`, `bullmq job`, `bullmq events`, and `bullmq flow`.
- Accept only `msg.cmd` for command dispatch and only the native Job Scheduler command names and fields.
- `msg.cmd` dispatch maps to explicit BullMQ calls only. Never expose arbitrary method names through it.
- Record unsupported BullMQ behavior with a reason instead of silently omitting it.

## Dependencies

- BullMQ is pinned to an exact version. Do not widen the range; `package.json` holds the value and `test/package-contract.test.js` enforces it.
- Changing the BullMQ pin means re-verifying the connection-readiness and shutdown paths against BullMQ's own source, not just running the suite. Three separate defects in the v5 to v6 upgrade came from behavior invisible at the public API: `close()` and `disconnect()` both await a connection-ready promise that never settles while Redis is unreachable, `Worker.close()` clears its lock-renewal and stalled-check timers only after the step that hangs, and `increaseMaxListeners` computes `getMaxListeners() + n`, which turns an unlimited emitter into a cap of 3. The code that works around these is in `bull-queue.js` (`forceDisconnect`, `closeBudgetFor` — including the PostgreSQL budget beyond pg's connection timeout — and the config node's single backend watcher, which replaced a per-node listener budget) and `lib/connections.js` (`skipWaitingForReady`, Redis-only: `createPostgresBackend` never reads it); each carries a comment naming the measured behavior it depends on. Read those, then confirm they still hold.
- The shutdown escape hatch is tied to the **Redis adapter**, not to the pin alone: `forceDisconnect` reaches into `backend.connection._client` because `RedisQueueBackend` is the only installed backend exposing a raw handle. The PostgreSQL adapter needs a different answer and has one — no raw disconnect, and a close budget that outlasts pg's own connection timeout instead of capping below it. Hold both to the same standard: measured against a real unreachable server, commented with what was measured, and re-verified when the pin moves. What the suite proves automatically is the shape, not the wall-clock number: `test/shutdown.test.js` drives ten redeploys against a real local blackhole socket and asserts that the producer command rejects, that close outlives the Redis-only fast budget, and that no client socket survives (`process.getActiveResourcesInfo()`). It shortens `connectionTimeoutMillis` to do so, because ten full-length closes would be a hundred-second test. The full-length number is therefore a **manual** measurement, not a regression test: with the shipped 10-second `connectionTimeoutMillis`, `Queue`, `Worker`, `QueueEvents`, and `FlowProducer` each settled on their own in about 10.0 seconds against a blackholed server, leaving no active handles. Re-measured on BullMQ 6.7.14 with pg 8.23.1, three runs for each owner, each owner in its own process. The server accepted each connection and received the client startup packet before the timing started, and it never answered. Each owner made one connection. `close()` settled in 10.001-10.006 seconds for `Queue`, 9.996-10.000 seconds for `Worker`, 10.005-10.006 seconds for `QueueEvents`, and 10.005-10.007 seconds for `FlowProducer`. The node close handler, with the 11-second `POSTGRES_CLOSE_MS` budget, settled in 9.998-10.007 seconds for the four owners, so no close used more than the budget. The `Queue` command rejected with "Connection terminated due to connection timeout" when the close settled. After the close, `process.getActiveResourcesInfo()` listed no handle, and the process exited by itself 10-12 ms later in every run. Re-measure it by hand when the pin moves; a green suite does not re-confirm it.
- BullMQ 6.7.14 re-verification of the Redis workarounds. Measured by hand against a real Redis, with and without each workaround (`forceDisconnect`, and the lock-renewal and stalled-check cleanup):
  - `QueueEvents.close()` still does not settle on a connection that never became ready (it used the 1-second budget). Without `forceDisconnect`, the reconnect loops and timers kept the process alive.
  - A Worker that processed a job and then lost its connection (observed blocked in `BZPOPMIN`, or holding a job lock, before the cut) still leaves its lock-renewal timer, stalled-check timer and reconnecting sockets after `close()` gives up. Without the timer cleanup, the process stayed alive. With the workarounds, the process exited on its own within 6 seconds.
  - A Worker started while Redis is unreachable (refused, or accepting and never answering) still starts its lock-renewal timer: Worker autorun calls `run()` from the constructor. `close()` gives up after the 1-second budget with that timer active. Without the timer cleanup, the timer stayed active (re-measured on 6.7.14 with the cleanup removed). The cleanup is needed on cold starts too. On 6.3.1 a 30-second stalled-check timer from `worker.js` also outlived the workarounds in that case.
  - Ownership of the extra connection (BullMQ 6.3.9 and later), verified in `queue-base.js` and `create-backend.js`: `QueueEvents` is a blocking consumer, so BullMQ duplicates the client it receives for the main connection, and BullMQ owns and closes that duplicate. The package's original client is idle for `QueueEvents`, but the package must still close it. A Worker is not duplicated for its main connection: it uses the package's original client for regular commands (shared, so BullMQ never closes it, and the package must close it), and it has one BullMQ-owned duplicate for blocking commands. Do not drop the package's close of a Worker's original client. On the force path, `forceDisconnect` and BullMQ both disconnect the BullMQ-owned duplicates. That is harmless, and it is required.
  - Producer rejection: a refused connection rejects after about 1 second. A Redis server that accepts TCP and never answers leaves a producer command pending, with no bound, on 6.3.1 and on 6.7.14 alike. This is not a regression. The package does not bound it. A bound is not decided yet.
- Do not reintroduce `bull` or `sprintf-js`.
- The runtime floor is Node.js 24 with Node-RED 5.x, for the published package and for local development alike.

## Secrets

- Credentials belong in Node-RED credentials or environment variables. Never in examples, docs, logs, fixtures, snapshots, or committed flows.
- Never commit real credentials, Redis or PostgreSQL passwords, MemoryDB endpoints, or production private keys. One sanctioned exception: the local self-signed certificates in `test/deployments/tls-certs/` are committed Docker-only fixtures that grant access to nothing.
- Editor credential fields must not export secrets into flow JSON.
- MemoryDB tests read credentials only from environment variables.

## Runtime Invariants

- Never put BullMQ lock tokens in a Node-RED message.
- Repeat scheduler lookup and removal use exact scheduler ids. Never substring-match scheduler keys, and never call the deprecated repeatable-job APIs.
- Cluster and MemoryDB deployments default their BullMQ prefix to `{bull}`. A custom prefix must contain a Redis hash tag; `lib/connections.js` rejects one that does not. Redis-only: `prefix` is a Redis key-namespacing concept and is never sent on the PostgreSQL path.
- Do not pass arbitrary ioredis options through messages or editor fields.
- Keep TLS certificate verification on by default. Disable it only for a controlled deployment that cannot be given a trusted CA.
