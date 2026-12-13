# Connection Guide

BullMQ v6 stores a queue in either Redis or PostgreSQL. Each `bullmq-queue-server` config node picks one with **Backend**; everything below the Redis heading applies to the Redis backend only, and the PostgreSQL section states what changes.

## Standalone Redis

Use deployment `single`, host, port, optional database, optional username/password, and optional TLS.

Producer commands fail fast so a Node-RED input handler errors instead of hanging forever: the BullMQ owner sets `skipWaitingForReady: true` and the socket keeps `maxRetriesPerRequest: 1`, which rejects in about a second when Redis refuses the connection. A Redis server that accepts the connection and does not answer leaves the command waiting. Workers and QueueEvents use the persistent retry behavior BullMQ requires (`maxRetriesPerRequest: null`). Producer commands have no time limit of their own. See "Producer Commands Wait Or Keep Failing" in docs/TROUBLESHOOTING.md for the cases that this causes.

The offline queue stays enabled for producers too, which departs from BullMQ's production guide. Disabling it does fail faster, but it also rejects messages emitted during the brief connection window after a Node-RED deploy.

Every data connection reconnects with exponential backoff floored at 1s and capped at 20s, which is what [BullMQ's production guide](https://docs.bullmq.io/guide/going-to-production) recommends. Cluster discovery uses the same range through `clusterRetryStrategy`, and Sentinel discovery uses it through `sentinelRetryStrategy`.

## PostgreSQL

Select backend `postgres`. The connection uses **Host**, **Port** (5432), **Database Name**, **Username**, the password credential, and three PostgreSQL-only fields: **Schema**, **Pool Max**, and **Migrations**. BullMQ owns every PostgreSQL connection — a pool per backend plus one dedicated `LISTEN` client for each Worker and QueueEvents backend — so this package creates none of its own on that path, and there is no raw client to reach for.

A blank **Username** or **Database Name** is not "no value": node-postgres falls back to the `PGUSER`/`PGDATABASE` environment variables and then to the operating-system user name, so a blank field takes its value from the Node-RED process's environment. Set both explicitly unless that fallback is deliberate.

`pg` is a dependency of this package, pinned to an exact version. It is installed with the package. Do not install it separately.

PostgreSQL 13 is the floor BullMQ enforces and 14 is what it recommends; an older server is rejected with its version named. The server version is checked on connect, so a downgrade is reported rather than discovered mid-job.

### Schema

BullMQ's tables live in a schema, `bullmq` by default. Separate schemas keep independent queue sets in one database, and the schema name is validated before any I/O — an invalid name throws out of the queue constructor rather than reaching the server.

### Migrations

**Migrations** on (the default) runs BullMQ's migrator when the connection is first established, which issues `CREATE SCHEMA IF NOT EXISTS` and brings the schema to the version this BullMQ release expects. It is safe with several queues, workers, and event listeners starting at once: the migrator takes a PostgreSQL advisory lock, so concurrent starts converge on one migration rather than racing.

Turn it off where the database user is not permitted to change the schema, and apply BullMQ's migrations out of band. A queue pointed at a database whose schema is missing then reports that as an actionable error naming the schema, not a stack trace, and the node stays usable. BullMQ 6.7.14 accepts a schema that an older BullMQ release migrated, without an error. That schema lacks the newer SQL. Existing behavior and new features both need the newer SQL. For example, migration 0005 fixes the order in which a `bullmq flow` parent is released, and `deduplication.reschedule` needs migration 0006 and does nothing without it. Each time you upgrade this package, apply BullMQ's new migrations before you deploy it.

With **Migrations** off, each node that connects to an older schema writes one warning with `node.warn()`. It shows in the Debug sidebar with warning styling, and in the Node-RED log at warn level. It is not an error: the queue runs, and Catch nodes do not trigger. The warning names the schema, the latest applied migration and the latest migration that BullMQ ships. It lists each missing migration. For migration 0005 it says that a `bullmq flow` parent can be released before all its children finish. For migration 0006 it says that `deduplication.reschedule` does nothing. For migration 0013 it says that `getJobs` can select incorrect jobs when you request a range of waiting or active jobs in ascending order. For the other missing migrations it gives the name. It ends with a link to the BullMQ guide: <https://docs.bullmq.io/guide/postgresql#migrations>. The node reads the version with one short read-only transaction on BullMQ's `migration` table, on one client of the pool BullMQ already opened for that node. The server stops the read after 2 seconds of waiting for a lock, or after 5 seconds in all, and the node then gives no warning. It changes nothing in the schema. If the `migration` table does not exist, BullMQ's own "not initialized" error applies and the node adds nothing. When the check ends, the node writes the debug-level log line `PostgreSQL schema check done for <schema>`.

The check runs each time a node starts its PostgreSQL connection: at deploy, at redeploy, and at Node-RED restart. It does not run again when the connection drops and the pool reconnects, because BullMQ gives no event for that. A schema that you migrated while Node-RED ran stops the warning at the next deploy.

Two ways to migrate, from an older schema:

1. Turn **Migrations** on and deploy. Wait until the queue's nodes show **connected**, then turn **Migrations** off again and deploy. If you turn it off before **connected** shows, the migration can still be waiting for its lock, and the warning comes back. The migrator brings the schema to the latest version. This needs a database user that can change the schema, because the queue connects with the **Username** of the queue configuration node. If that user cannot change the schema, use step 2 with a migrator user.
2. Apply the migrations yourself, with a database user that can change the schema. Use the same **Host**, **Port**, **Database Name** and **Schema** as the queue configuration node. If you use other values, the script migrates a different schema and the warning stays. Save this script in the Node-RED user directory (where this package and `pg` are installed) and run it there with `node`:

   ```js
   const fs = require("node:fs");
   // Load the same bullmq and pg that this package uses, not another copy.
   const pkg = require.resolve("@pauldeng/node-red-contrib-bullmq");
   const { runMigrations } = require(
     require.resolve("bullmq", { paths: [pkg] }),
   );
   const { Client } = require(require.resolve("pg", { paths: [pkg] }));

   (async () => {
     const client = new Client({
       host: "<Host>",
       port: 5432, // <Port>
       database: "<Database Name>", // if blank in the node: PGDATABASE of the Node-RED process, else the queue's user name
       user: "<migrator user>",
       password: process.env.PGPASSWORD,
       // Keep this block the same as the TLS fields of the queue configuration node.
       // Leave it out if the queue does not use TLS.
       ssl: {
         rejectUnauthorized: true, // Verify TLS
         ca: fs.readFileSync("<CA file>", "utf8"), // only if the node sets CA; leave out to use the built-in trusted CAs
         servername: "<TLS Server Name>", // only if the node sets TLS Server Name
         cert: fs.readFileSync("<client certificate file>", "utf8"), // mutual TLS only
         key: fs.readFileSync("<client key file>", "utf8"), // mutual TLS only
       },
     });
     await client.connect();
     await runMigrations(client, "<Schema>"); // "bullmq" if Schema is blank
     await client.end();
   })();
   ```

   `runMigrations` needs one dedicated `pg` client, not a pool. See the BullMQ guide: <https://docs.bullmq.io/guide/postgresql#migrations>.

   Both ways need the `CREATE` privilege on the database, even when the schema already exists, because BullMQ runs `CREATE SCHEMA IF NOT EXISTS` first. If the database authenticates by client certificate, use the migrator user's own certificate and key in the `ssl` block, not the queue's.

   If the migrator user is not the user the queue connects with, and you grant `EXECUTE` on the schema's functions yourself (no `PUBLIC` default), grant it again to the queue's user after the script. Migrations replace some functions, and a new function does not keep the old grants. Without the grant, commands fail with `permission denied for function`.

### Pool sizing

**Pool Max** is the maximum connections in _each_ pool, defaulting to 2. Blank means the default; `0` is rejected, because a pool that can never hand out a connection cannot run a queue.

There is one pool per BullMQ resource, not one per config node. BullMQ builds a fresh pool for every `Queue`, `Worker`, `QueueEvents`, and `FlowProducer`; Worker and QueueEvents also establish one dedicated `LISTEN` connection outside their pools. A config node feeding one `bullmq cmd`, one `bullmq run`, one `bullmq events`, and one `bullmq flow` therefore costs up to 4 × **Pool Max** + 2 server connections — 10 at the default.

Unlike Redis, PostgreSQL has a hard server-wide ceiling — `max_connections`, commonly 100, shared with every other client. Multiply the figure above by every config node and every Node-RED instance pointed at the database before assuming headroom. Raise `max_connections`, or put a pooler in front, rather than guessing.

node-postgres applies the same 10-second connection timeout to waiting for a free pooled connection as it does to opening a new one. A saturated pool can therefore fail an operation with `timeout exceeded when trying to connect` rather than merely running slower. Worker **Concurrency** does not require a one-to-one pool size: each database operation releases its client. Start with the default, raise **Pool Max** only when observed pool waits justify it, then check the total against `max_connections`.

### TLS

The shared TLS fields apply: enabling **TLS** builds the `ssl` object node-postgres receives, with the CA, client certificate, client key, and verification settings. One difference from Redis: node-postgres derives the TLS server name from the connection host when that host is a hostname, so **TLS Server Name** takes effect only when **Host** is a literal IP address.

### What PostgreSQL does not have

- No Cluster and no Sentinel. Those are Redis topologies; **Deployment** is hidden for PostgreSQL, and high availability is the database's own concern.
- No key prefix. `prefix` is a Redis key-namespacing concept and is not sent, so the hash-tag rules below do not apply.
- No raw client access, which is why shutdown differs — see the PostgreSQL step in [ARCHITECTURE.md](ARCHITECTURE.md#shutdown).
- `clean` with state `active` counts `msg.grace` from the enqueue time and ignores the job lock, so it can remove a job that a worker is running. Redis skips locked jobs. Do not clean `active` on PostgreSQL.
- Numeric retention (a numeric Keep Failed, or a `removeOnFail` count) that evicts a failed flow child does not release its parent, which stays in waiting-children. Redis releases it. `removeOnFail: true` releases the parent on both backends.
- Three operations in BullMQ 6.7.14's PostgreSQL adapter throw `operation '...' is not implemented yet`: `trimEvents`, `removeDeprecatedPriorityKey`, and `paginate` for anything other than a flow's `:dependencies` and `:processed` keys. None is on a path these nodes use today.
- Event rows are never trimmed. The adapter's `publishEvent` ignores the `maxEvents` argument, so the events table grows for as long as the queue is used. Prune it out of band if a flow leans on `bullmq events`.
- BullMQ's own PostgreSQL documentation reports lower job-processing throughput than Redis, with `addBulk` close to parity. Treat Redis as the faster backend for high job rates and PostgreSQL as the one that removes a second datastore from the deployment.

## Redis Protocol And ioredis Defaults

This package uses ioredis 6.1.1, pinned exactly. The package never sets the ioredis `protocol` option. ioredis 6 uses RESP3 by default and starts each connection with `HELLO 3`. The data connections of this package use RESP3: producer, worker, worker blocking, events client, events reader, and FlowProducer. On Redis Cluster, ioredis also opens a short-lived slot refresher connection (named `ioredis-cluster(refresher)`) with RESP2. The tests do not check that connection. This holds on single, Cluster, and Sentinel deployments, with and without TLS. The Docker deployment tests check it with `CLIENT LIST` (`resp=3`). The baseline was ioredis 5.11.1: it used RESP2 (`resp=2`) on the same sockets, on the same seven Redis topologies.

Redis 5 has no `HELLO` command. On Redis 5, ioredis falls back to RESP2 and the nodes work. An ACL that denies `-hello` does not stop RESP3: Redis 6.2, 7.4, and 8.12.2 do not enforce it. No `+hello` permission is required.

ioredis 6 changes three defaults. They apply to every connection of this package:

- `keepAlive` is now 30000 ms (it was 0).
- `protocol` is now 3 (it was 2).
- `maintNotifications` is now `"auto"`. This applies to standalone and Sentinel connections. ioredis 6.1.1 sets it to `"disabled"` on every Cluster data connection.

Sentinel connections now also use the protocol. The package does not set these options. Verify them again when you change the ioredis version.

## Production Redis Configuration

Redis must use `maxmemory-policy=noeviction`; evicting arbitrary BullMQ keys can corrupt queue behavior. Redis data must also be durable. For self-managed Redis, BullMQ recommends Append Only File (AOF) persistence, commonly with writes flushed once per second. For managed Redis, enable the provider's durable persistence and backup features appropriate to the job-loss tolerance of the deployment.

## Redis Cluster

Use deployment `cluster` and provide startup nodes as a comma- or newline-separated endpoint list.

Cluster auth and TLS are applied through ioredis `redisOptions`. The runtime always sets a DNS lookup passthrough for cluster discovery, including non-TLS deployments.

The BullMQ prefix must contain a Redis hash tag. Untagged Cluster prefixes are rejected to prevent `CROSSSLOT` failures.

A hash tag is the part of the prefix in braces. Redis puts all keys with the same tag on one cluster node. Guide: [BullMQ Redis Cluster](https://docs.bullmq.io/bull/patterns/redis-cluster).

`{bull}` is the default. Independent queues may use different tagged prefixes — `{orders}`, `{emails}` — to spread load across cluster nodes. Prefixes used in one `bullmq flow` tree or `FlowProducer.addBulk` batch must instead contain the same Redis hash tag because BullMQ updates those queues atomically and all involved keys must share a slot. Exact prefixes may differ, such as `{flow}:orders` and `{flow}:emails`; each worker must use the exact prefix assigned to its queue in the flow.

## AWS MemoryDB

Use deployment `cluster`.

Typical settings:

- cluster endpoint and port as a startup node;
- ACL username and password;
- TLS enabled;
- prefix `{bull}`;
- client located in a VPC/network path that can reach MemoryDB.

Do not write MemoryDB credentials into flows, examples, docs, or logs.

## Sentinel

Use deployment `sentinel` and configure:

- Sentinel endpoints;
- master name;
- optional Redis data-node username/password;
- optional Sentinel username/password;
- optional TLS for Redis data nodes;
- optional TLS for Sentinel discovery.

Sentinel authentication is separate from Redis data-node authentication.

## Cluster And Sentinel Endpoint Lists

Cluster startup nodes and Sentinel discovery lists accept host names, `host:port`, bare IPv6 with the default port, bracketed IPv6 such as `[2001:db8::1]:6379`, and `redis://` or `rediss://` URLs. Explicit URL schemes must agree with the applicable TLS setting: Cluster endpoints use `tls`, and Sentinel discovery endpoints use `sentinelTls`.

URL credentials are rejected. Store Redis and Sentinel usernames/passwords in the config node credential fields instead of embedding them in an endpoint.

## TLS

TLS behavior and options:

- rejects unauthorized certificates by default;
- optional CA;
- optional client certificate;
- optional client private key;
- optional server name.

These fields serve both backends. Disable verification only when the deployment cannot be configured with a trusted CA and the risk is understood.

## Secrets And Imported Flows

Passwords, CA data, client certificates, and private keys are read only from Node-RED credentials.

BullMQ stores job names, payloads, results, and failure details in clear text, in Redis or in PostgreSQL alike. Avoid sensitive job data; when it is unavoidable, encrypt sensitive fields before sending the job to `bullmq cmd` or `bullmq flow` and decrypt them only in a trusted worker path.
