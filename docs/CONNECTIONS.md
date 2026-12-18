# Connection Guide

BullMQ v6 stores a queue in Redis or in PostgreSQL. Each `bullmq-queue-server` config node selects one with **Backend**. The Redis deployment and protocol sections apply to Redis. The PostgreSQL section describes PostgreSQL. The shared TLS and credential guidance applies to both backends.

## Standalone Redis

Use deployment `single`. Set the host and the port. You can also set the database, the username, the password, and TLS.

Producer commands fail fast when Redis refuses the connection. The BullMQ owner sets `skipWaitingForReady: true`. The socket keeps `maxRetriesPerRequest: 1`. This rejects the command in about one second, and the Node-RED input handler gives an error.

A Redis server that accepts the connection and does not answer leaves the command waiting. Workers and QueueEvents use the persistent retry behavior that BullMQ requires (`maxRetriesPerRequest: null`). Producer commands have no time limit of their own. See "Producer Commands Wait Or Keep Failing" in docs/TROUBLESHOOTING.md for the cases that this causes.

The offline queue stays on for producers too. This departs from BullMQ's production guide. If you turn it off, producers fail faster. But they can also reject the Redis commands that a producer issues in the brief connection window after a Node-RED deploy.

Every data connection reconnects with exponential backoff. The delay has a floor of 1 s and a cap of 20 s. [BullMQ's production guide](https://docs.bullmq.io/guide/going-to-production) recommends this. Cluster discovery uses the same range through `clusterRetryStrategy`. Sentinel discovery uses it through `sentinelRetryStrategy`.

## PostgreSQL

Select backend `postgres`. The connection uses **Host**, **Port** (5432), **Database Name**, **Username**, the password credential, and three PostgreSQL-only fields. These fields are **Schema**, **Pool Max**, and **Migrations**. BullMQ owns every PostgreSQL connection. It owns one pool for each backend, and one dedicated `LISTEN` client for each Worker and QueueEvents backend. This package creates no connection of its own on that path. It has no raw client.

A blank **Username** or **Database Name** is not "no value". node-postgres uses the `PGUSER` or `PGDATABASE` environment variable. If that variable is not set, it uses the operating-system user name. Thus a blank field takes its value from the environment of the Node-RED process. Set both fields explicitly, unless you want this default.

`pg` is a dependency of this package. It is pinned to an exact version and installed with the package. Do not install it separately.

BullMQ enforces PostgreSQL 13 as the minimum version and recommends 14. BullMQ rejects an older server and names its version. It checks the server version on connect. Thus it reports a downgrade at connect time, not in the middle of a job.

### Schema

BullMQ's tables live in a schema. The default is `bullmq`. Separate schemas keep independent queue sets in one database. BullMQ validates the schema name before any I/O. An invalid name throws an error out of the queue constructor and never reaches the server.

### Migrations

If **Migrations** is on (the default), BullMQ's migrator runs when the connection is first established. It issues `CREATE SCHEMA IF NOT EXISTS`. It brings the schema to the version that this BullMQ release expects. This is safe when several queues, workers, and event listeners start at once. The migrator takes a PostgreSQL advisory lock. Thus concurrent starts converge on one migration and do not race.

Turn **Migrations** off where the database user cannot change the schema. Then apply BullMQ's migrations yourself. If a queue points at a database where the schema is missing, it reports an actionable error that names the schema, not a stack trace. The node stays usable.

BullMQ 6.7.15 accepts, without an error, a schema that an older BullMQ release migrated. That schema lacks the newer SQL. Existing behavior and new features both need the newer SQL. For example, migration 0005 fixes the order in which a `bullmq flow` parent is released. `deduplication.reschedule` needs migration 0006 and does nothing without it. Each time you upgrade this package, apply BullMQ's new migrations before you deploy it.

If **Migrations** is off, each node that connects to an older schema writes one warning with `node.warn()`. The warning shows in the Debug sidebar with warning style. It also shows in the Node-RED log at warn level. It is not an error. The queue runs and Catch nodes do not trigger.

The warning names the schema, the latest applied migration, and the latest migration that BullMQ ships. It lists each missing migration. For migration 0005, it says that a `bullmq flow` parent can be released before all its children finish. For migration 0006, it says that `deduplication.reschedule` does nothing. For migration 0013, it says that `getJobs` can select incorrect jobs when you request a range of waiting or active jobs in ascending order. For the other missing migrations, it gives the name. It ends with a link to the BullMQ guide at <https://docs.bullmq.io/guide/postgresql#migrations>.

The node reads the version with one short read-only transaction on BullMQ's `migration` table. The transaction uses one client of the pool that BullMQ already opened for that node. The server stops the read after it waits 2 seconds for a lock, or after 5 seconds in total. The node then gives no warning. The check changes nothing in the schema. If the `migration` table does not exist, BullMQ's own "not initialized" error applies and the node adds nothing. When the check ends, the node writes the debug-level log line `PostgreSQL schema check done for <schema>`.

The check runs each time a node starts its PostgreSQL connection. This occurs at deploy, at redeploy, and at Node-RED restart. It does not run again when the connection drops and the pool reconnects, because BullMQ gives no event for that. If you migrated the schema while Node-RED ran, the warning stops at the next deploy.

Use one of two options to migrate an older schema:

1. Turn **Migrations** on and deploy. Wait until the nodes of the queue show **connected**. Then turn **Migrations** off and deploy again. If you turn it off before **connected** shows, the migration can still wait for its lock. Then the warning comes back. The migrator brings the schema to the latest version. This needs a database user that can change the schema, because the queue connects with the **Username** of the queue configuration node. If that user cannot change the schema, use option 2 with a migrator user.
2. Apply the migrations yourself with a database user that can change the schema. Use the same **Host**, **Port**, **Database Name** and **Schema** as the queue configuration node. If you use other values, the script migrates a different schema and the warning stays. Save this script in the Node-RED user directory (where this package and `pg` are installed). Run it there with `node`:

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

   `runMigrations` needs one dedicated `pg` client, not a pool. See the BullMQ guide at <https://docs.bullmq.io/guide/postgresql#migrations>.

   Both options need the `CREATE` privilege on the database, even when the schema already exists, because BullMQ runs `CREATE SCHEMA IF NOT EXISTS` first. If the database authenticates by client certificate, use the certificate and key of the migrator user in the `ssl` block, not those of the queue.

   If the migrator user is not the user that the queue connects with, and you grant `EXECUTE` on the schema's functions yourself (no `PUBLIC` default), grant it again to the queue user after the script. Migrations replace some functions, and a new function does not keep the old grants. Without the grant, commands fail with `permission denied for function`.

### Pool sizing

**Pool Max** is the maximum number of connections in _each_ pool. The default is 2. If the field is blank, the default applies. The package rejects `0`, because a pool that can never give a connection cannot run a queue.

There is one pool for each BullMQ resource, not one for each config node. BullMQ builds a new pool for every `Queue`, `Worker`, `QueueEvents`, and `FlowProducer`. Worker and QueueEvents also establish one dedicated `LISTEN` connection outside their pools. Thus a config node that feeds one `bullmq cmd`, one `bullmq run`, one `bullmq events`, and one `bullmq flow` uses up to 4 × **Pool Max** + 2 server connections. At the default, this is 10.

Unlike Redis, PostgreSQL has a hard server-wide limit. This limit is `max_connections`, commonly 100, shared with every other client. Multiply the figure above by every config node and every Node-RED instance that points at the database. Do this before you assume that there is spare capacity. Raise `max_connections`, or put a pooler in front. Do not guess.

node-postgres applies the same 10-second connection timeout to the wait for a free pooled connection and to the opening of a new one. Thus a saturated pool can fail an operation with `timeout exceeded when trying to connect`. It does not only run slower.

Worker **Concurrency** does not need a pool of the same size, because each database operation releases its client. Start with the default. Raise **Pool Max** only when the pool waits that you observe justify it. Then check the total against `max_connections`.

### TLS

The shared TLS fields apply. If you enable **TLS**, the package builds the `ssl` object that node-postgres receives. The object has the CA, the client certificate, the client key, and the verification settings. Redis differs in one way. node-postgres derives the TLS server name from the connection host when that host is a hostname. Thus **TLS Server Name** has an effect only when **Host** is a literal IP address.

### What PostgreSQL does not have

- No Cluster and no Sentinel. These are Redis topologies. **Deployment** is hidden for PostgreSQL. If you need high availability, configure it in your PostgreSQL deployment.
- No key prefix. `prefix` is a Redis concept for key namespaces. The package does not send it. Thus the hash-tag rules below do not apply.
- No raw client access. For this reason, shutdown differs. See the PostgreSQL step in [ARCHITECTURE.md](ARCHITECTURE.md#shutdown).
- `clean` with state `active` counts `msg.grace` from the enqueue time and ignores the job lock. It can remove a job that a worker runs. Redis skips locked jobs. Do not clean `active` on PostgreSQL.
- Numeric retention (a numeric Keep Failed, or a `removeOnFail` count) that removes a failed flow child does not release its parent. The parent stays in waiting-children. Redis releases it. `removeOnFail: true` releases the parent on both backends.
- Three operations in the PostgreSQL adapter of BullMQ 6.7.15 throw `operation '...' is not implemented yet`. They are `trimEvents`, `removeDeprecatedPriorityKey`, and `paginate` for anything other than the `:dependencies` and `:processed` keys of a flow. No path that these nodes use today calls them.
- Nothing trims event rows. The `publishEvent` function of the adapter ignores the `maxEvents` argument. Thus the events table grows for as long as the queue is used. If a flow depends on `bullmq events`, prune the table yourself.
- The PostgreSQL documentation of BullMQ reports lower job throughput than Redis. `addBulk` is close to parity. Use Redis as the faster backend for high job rates. Use PostgreSQL to remove a second datastore from the deployment.
- `removeJobScheduler` can leave one delayed successor job when a worker claims the job of the scheduler at the same moment. This is a BullMQ race on PostgreSQL (seen with BullMQ 6.3.1; not checked again on 6.7.14).

## Redis Protocol And ioredis Defaults

This package uses ioredis 6.2.0, pinned exactly. The package never sets the ioredis `protocol` option. ioredis 6 uses RESP3 by default and starts each data connection with `HELLO 3`. The data connections of this package use RESP3: producer, worker, worker blocking, events client, events reader, and FlowProducer. On Redis Cluster, ioredis also opens a short-lived slot refresher connection (named `ioredis-cluster(refresher)`) with RESP2. The tests do not check that connection.

This holds on single, Cluster, and Sentinel deployments, with and without TLS. The Docker deployment tests check it with `CLIENT LIST` (`resp=3`). The baseline was ioredis 5.11.1. It used RESP2 (`resp=2`) on the same sockets, on the same seven Redis topologies.

Redis 5 has no `HELLO` command. On Redis 5, ioredis uses RESP2 and the nodes work. An ACL that denies `-hello` does not stop RESP3. Redis 6.2, 7.4, and 8.12.2 do not enforce it. No `+hello` permission is required.

ioredis 6 changes three defaults. They apply to every connection of this package:

- `keepAlive` is now 30000 ms (it was 0).
- `protocol` is now 3 (it was 2).
- `maintNotifications` is now `"auto"`. This applies to standalone and Sentinel connections. ioredis 6.2.0 sets it to `"disabled"` on every Cluster data connection.

ioredis 6.2.0 uses RESP3 by default for Sentinel discovery connections, as well as for Redis data connections. The package does not set these options. The TLS switches control encryption separately. Verify them again when you change the ioredis version.

## Production Redis Configuration

Redis must use `maxmemory-policy=noeviction`. If Redis evicts arbitrary BullMQ keys, it can corrupt queue behavior. Redis data must also be durable. For self-managed Redis, BullMQ recommends Append Only File (AOF) persistence, commonly with writes flushed once each second. For managed Redis, enable the durable persistence and backup features of the provider. Choose features that suit the job-loss tolerance of the deployment.

## Redis Cluster

Use deployment `cluster`. Provide the startup nodes as an endpoint list. Separate the endpoints with commas or newlines.

The runtime applies cluster auth and TLS through the ioredis `redisOptions`. The runtime always sets a DNS lookup passthrough for cluster discovery, also for non-TLS deployments.

The BullMQ prefix must contain a Redis hash tag. The package rejects untagged Cluster prefixes to prevent `CROSSSLOT` failures.

A hash tag is the part of the prefix in braces. Redis puts all keys with the same tag on one cluster node. Redis uses only the first pair of braces. That pair must not be empty, so the package rejects a prefix such as `{}{bull}`. See the guide [BullMQ Redis Cluster](https://docs.bullmq.io/bull/patterns/redis-cluster).

`{bull}` is the default. Independent queues can use different tagged prefixes to spread load across cluster nodes, for example `{orders}` and `{emails}`. Prefixes that one `bullmq flow` tree or one `FlowProducer.addBulk` batch uses must contain the same Redis hash tag. BullMQ updates those queues atomically, and all involved keys must share a slot. The exact prefixes can differ, for example `{flow}:orders` and `{flow}:emails`. Each worker must use the exact prefix that is assigned to its queue in the flow.

Redis 8.12 refuses to start a cluster node when `cluster-bus-port-protected-mode` is on and `tls-cluster` is off. The `cluster-auth` test topology sets `cluster-bus-port-protected-mode no`. This is a server-side setting, not a package setting. Redis 7.x does not know this directive.

## AWS MemoryDB

Use deployment `cluster`.

Typical settings:

- the cluster endpoint and port as a startup node
- the ACL username and password
- TLS on
- prefix `{bull}`
- a client in a VPC or network path that can reach MemoryDB

Do not write MemoryDB credentials into flows, examples, docs, or logs.

## Sentinel

Use deployment `sentinel` and configure:

- the Sentinel endpoints
- the master name
- an optional username and password for the Redis data node
- an optional username and password for Sentinel
- optional TLS for Redis data nodes
- optional TLS for Sentinel discovery

Sentinel authentication is separate from Redis data-node authentication.

The two TLS switches are independent. **TLS** encrypts the connection to the Redis master. **Sentinel TLS** encrypts the discovery connections to the Sentinels. Package versions before 3.0.1 sent master traffic without TLS when only **TLS** was on.

## Cluster And Sentinel Endpoint Lists

Cluster startup nodes and Sentinel discovery lists accept host names, `host:port`, bare IPv6 with the default port, bracketed IPv6 such as `[2001:db8::1]:6379`, and `redis://` or `rediss://` URLs. An explicit URL scheme must agree with the applicable TLS setting. Cluster endpoints use `tls`. Sentinel discovery endpoints use `sentinelTls`.

The package rejects URL credentials. Store the Redis and Sentinel usernames and passwords in the credential fields of the config node. Do not embed them in an endpoint.

## TLS

TLS behavior and options:

- the node rejects unauthorized certificates by default
- an optional CA
- an optional client certificate
- an optional client private key
- an optional server name

These fields serve both backends. Disable verification only when you cannot configure the deployment with a trusted CA and you understand the risk.

## Secrets And Imported Flows

The package reads passwords, CA data, client certificates, and private keys only from Node-RED credentials.

BullMQ stores job names, payloads, results, and failure details in clear text, in Redis and in PostgreSQL. Avoid sensitive job data. If you cannot avoid it, encrypt sensitive fields before you send the job to `bullmq cmd` or `bullmq flow`. Decrypt them only in a trusted worker path.
