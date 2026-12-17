const assert = require("node:assert/strict");
const test = require("node:test");

const {
  buildBullMQOptions,
  buildRedisDescriptor,
  normalizeQueueConfig,
  normalizePostgresConfig,
  parseEndpointList,
} = require("../lib/connections");

// Every other connection and config check lives in the live suites. A rejected config node,
// the stale or blank settings that must keep working, keep counts, telemetry names and a
// producer that fails fast are all asserted on a real Node-RED with a real store in
// test/integration-standalone.test.js ("an invalid config node logs its diagnostic ...", "a
// config node with a blank backend ...", "a bullmq cmd command is rejected, not queued ...").
// The tests below stay, each for the reason on its comment (GOAL.md section 5).

// K4: the exact ioredis options each role receives (credentials, TLS, retry limit); a live Redis shows only that a connection works.
test("builds role-specific standalone Redis descriptors", () => {
  const config = normalizeQueueConfig(
    {
      name: "secure",
      address: "redis.example.test",
      port: "6380",
      username: "default",
      tls: true,
      tlsServerName: "redis.example.test",
    },
    { password: "secret" },
  );

  const producer = buildRedisDescriptor(config, "producer");
  assert.equal(producer.kind, "single");
  assert.equal(producer.options.host, "redis.example.test");
  assert.equal(producer.options.port, 6380);
  assert.equal(producer.options.username, "default");
  assert.equal(producer.options.password, "secret");
  assert.equal(producer.options.maxRetriesPerRequest, 1);
  assert.deepEqual(producer.options.tls, {
    rejectUnauthorized: true,
    servername: "redis.example.test",
  });

  const worker = buildRedisDescriptor(config, "worker");
  assert.equal(worker.options.maxRetriesPerRequest, null);
});

// K4: the exact Cluster options (startup nodes, hash-tag prefix, retry strategy); the Docker matrix (test:deployments) shows only that a two-node cluster works. The MemoryDB hostname lookup is K1: MemoryDB is not available locally.
test("builds Cluster and MemoryDB descriptors with a BullMQ hash-tag prefix", () => {
  const config = normalizeQueueConfig(
    {
      name: "basecasts",
      deployment: "cluster",
      clusterNodes:
        "clustercfg.memdb.example.test:6379,redis-2.example.test:6380",
      username: "pdeng",
      tls: true,
    },
    { password: "secret" },
  );

  const descriptor = buildRedisDescriptor(config, "producer");
  assert.equal(descriptor.kind, "cluster");
  assert.deepEqual(descriptor.startupNodes, [
    { host: "clustercfg.memdb.example.test", port: 6379 },
    { host: "redis-2.example.test", port: 6380 },
  ]);
  assert.equal(descriptor.options.redisOptions.username, "pdeng");
  assert.equal(descriptor.options.redisOptions.password, "secret");
  assert.deepEqual(descriptor.options.redisOptions.tls, {
    rejectUnauthorized: true,
  });
  // MemoryDB: the cluster-node hostname is kept as the TLS name, so the lookup returns it unchanged.
  let looked;
  descriptor.options.dnsLookup("some-host", (err, address) => {
    looked = { err, address };
  });
  assert.deepEqual(looked, { err: null, address: "some-host" });
  assert.equal(descriptor.options.slotsRefreshTimeout, 2000);
  assert.equal(descriptor.options.maxRedirections, 16);

  const bullmqOptions = buildBullMQOptions(config, descriptor);
  assert.equal(bullmqOptions.prefix, "{bull}");

  // A Cluster prefix that carries its own hash tag is kept as it is.
  assert.equal(
    normalizeQueueConfig({
      name: "clustered",
      deployment: "cluster",
      clusterNodes: "redis.example.test:6379",
      prefix: "queues:{bull}",
    }).prefix,
    "queues:{bull}",
  );
});

// K4: the exact Sentinel options (separate Sentinel auth and TLS, master name); the Docker matrix shows only that a failover-capable set works on 127.0.0.1.
test("builds Sentinel descriptors with separate Sentinel auth and TLS", () => {
  const config = normalizeQueueConfig(
    {
      name: "sentinel-queue",
      deployment: "sentinel",
      sentinels: "sentinel-1.example.test:26379\nsentinel-2.example.test:26379",
      sentinelMasterName: "mymaster",
      username: "data-user",
      sentinelUsername: "sentinel-user",
      tls: true,
      tlsRejectUnauthorized: false,
      sentinelTls: true,
    },
    { password: "data-secret", sentinelPassword: "sentinel-secret" },
  );

  const descriptor = buildRedisDescriptor(config, "worker");
  assert.equal(descriptor.kind, "single");
  assert.deepEqual(descriptor.options.sentinels, [
    { host: "sentinel-1.example.test", port: 26379 },
    { host: "sentinel-2.example.test", port: 26379 },
  ]);
  assert.equal(descriptor.options.name, "mymaster");
  assert.equal(descriptor.options.username, "data-user");
  assert.equal(descriptor.options.password, "data-secret");
  assert.equal(descriptor.options.sentinelUsername, "sentinel-user");
  assert.equal(descriptor.options.sentinelPassword, "sentinel-secret");
  assert.equal(descriptor.options.enableTLSForSentinelMode, true);
  assert.deepEqual(descriptor.options.tls, {
    rejectUnauthorized: false,
  });
  assert.deepEqual(descriptor.options.sentinelTLS, {
    rejectUnauthorized: false,
  });
  assert.equal(descriptor.options.maxRetriesPerRequest, null);
});

// K4: ioredis receives the client certificate and key, and only a producer skips waiting for ready; a live Redis shows only that a connection works.
test("forwards the client cert and key, and sets skipWaitingForReady for producers only", () => {
  const config = normalizeQueueConfig(
    { name: "mtls", address: "redis.example.test", tls: true },
    { tlsCa: "ca-pem", tlsCert: "cert-pem", tlsKey: "key-pem" },
  );
  for (const role of ["producer", "worker", "events"]) {
    const { ca, cert, key } = buildRedisDescriptor(config, role).options.tls;
    assert.deepEqual(
      { ca, cert, key },
      {
        ca: "ca-pem",
        cert: "cert-pem",
        key: "key-pem",
      },
    );
  }

  const connection = {};
  assert.equal(
    buildBullMQOptions(config, connection, undefined, "producer")
      .skipWaitingForReady,
    true,
  );
  for (const role of ["worker", "events"]) {
    assert.equal(
      Object.hasOwn(
        buildBullMQOptions(config, connection, undefined, role),
        "skipWaitingForReady",
      ),
      false,
      role,
    );
  }
});

// K4: the Sentinel TLS switch is independent of the data TLS switch; the Docker matrix enables both together.
test("sets Sentinel TLS independently of data TLS", () => {
  const sentinelOnly = buildRedisDescriptor(
    normalizeQueueConfig(
      {
        name: "sentinel-only",
        deployment: "sentinel",
        sentinels: "sentinel-a.example.test:26379",
        sentinelMasterName: "mymaster",
        tls: false,
        sentinelTls: true,
        tlsRejectUnauthorized: false,
        tlsServerName: "db.example.test",
      },
      { tlsCa: "ca-pem", tlsCert: "cert-pem", tlsKey: "key-pem" },
    ),
    "producer",
  );
  assert.equal(Object.hasOwn(sentinelOnly.options, "tls"), false);
  assert.equal(
    Object.hasOwn(sentinelOnly.options, "enableTLSForSentinelMode"),
    false,
  );
  assert.deepEqual(sentinelOnly.options.sentinelTLS, {
    rejectUnauthorized: false,
    servername: "db.example.test",
    ca: "ca-pem",
    cert: "cert-pem",
    key: "key-pem",
  });

  const dataOnly = buildRedisDescriptor(
    normalizeQueueConfig({
      name: "data-only",
      deployment: "sentinel",
      sentinels: "sentinel-a.example.test:26379",
      sentinelMasterName: "mymaster",
      tls: true,
      sentinelTls: false,
    }),
    "producer",
  );
  assert.equal(typeof dataOnly.options.tls, "object");
  // ioredis encrypts the master connection only when both are set.
  assert.equal(dataOnly.options.enableTLSForSentinelMode, true);
  assert.equal(Object.hasOwn(dataOnly.options, "sentinelTLS"), false);
});

test("reads TLS verification with surrounding whitespace as the runtime value", () => {
  for (const [value, expected] of [
    ["true ", true],
    [" TRUE", true],
    ["   ", true],
    [" false ", false],
  ]) {
    const config = normalizeQueueConfig({
      name: "q",
      tls: true,
      tlsRejectUnauthorized: value,
    });
    assert.equal(config.tlsRejectUnauthorized, expected, JSON.stringify(value));
  }
});

test("checks the Redis database number on standalone and Sentinel only", () => {
  const sentinel = {
    name: "q",
    deployment: "sentinel",
    sentinels: "sentinel.example.test:26379",
    sentinelMasterName: "mymaster",
  };
  assert.throws(
    () => normalizeQueueConfig({ ...sentinel, db: "oops" }),
    /Redis database must be a non-negative integer/,
  );
  assert.equal(normalizeQueueConfig({ ...sentinel, db: " 2 " }).db, 2);
  assert.equal(normalizeQueueConfig({ name: "q", db: "" }).db, undefined);
  assert.equal(
    normalizeQueueConfig({
      name: "q",
      deployment: "cluster",
      clusterNodes: "redis.example.test:6379",
      db: "oops",
    }).db,
    undefined,
  );
});

test("keeps endpoint text out of endpoint errors", () => {
  for (const endpoint of [
    "redis://user:MARKER@example.invalid:oops",
    "redis://?password=MARKER",
  ]) {
    assert.throws(
      () => parseEndpointList(endpoint),
      (err) => !String(err.message).includes("MARKER"),
    );
  }
});

// K4: the exact parse of array-valued and multi-host lists; a live topology shows only that it connects.
test("parses endpoint lists from strings and arrays", () => {
  assert.deepEqual(parseEndpointList("host-a:6379, host-b:6380"), [
    { host: "host-a", port: 6379 },
    { host: "host-b", port: 6380 },
  ]);
  assert.deepEqual(
    parseEndpointList([{ host: "host-c", port: "6381" }, "host-d:6382"]),
    [
      { host: "host-c", port: 6381 },
      { host: "host-d", port: 6382 },
    ],
  );
});

// K4: the exact parse of IPv6 and hostname endpoints; the matrix uses 127.0.0.1 only.
test("parses hostnames, IPv6, and credential-free Redis URLs", () => {
  assert.deepEqual(
    parseEndpointList(
      "host-a,host-b:6380,::1,[2001:db8::2]:6381,redis://host-c:6382,rediss://[2001:db8::3]:6383",
    ),
    [
      { host: "host-a", port: 6379 },
      { host: "host-b", port: 6380 },
      { host: "::1", port: 6379 },
      { host: "2001:db8::2", port: 6381 },
      { host: "host-c", port: 6382 },
      { host: "2001:db8::3", port: 6383 },
    ],
  );
});

// K4: the exact retry intervals (1 s to 20 s) cannot be observed without waiting out a real outage.
test("reconnect backoff uses the BullMQ production range for every role", () => {
  const config = normalizeQueueConfig({ name: "prod" }, {});

  for (const role of ["producer", "worker", "events"]) {
    const { options } = buildRedisDescriptor(config, role);
    assert.equal(typeof options.retryStrategy, "function", role);
    assert.equal(options.retryStrategy(1), 1000, role);
    assert.equal(options.retryStrategy(2), 2000, role);
    assert.equal(options.retryStrategy(50), 20000, role);
  }

  const cluster = buildRedisDescriptor(
    normalizeQueueConfig(
      { name: "prod", deployment: "cluster", clusterNodes: "node-a:6379" },
      {},
    ),
    "producer",
  );
  assert.equal(typeof cluster.options.redisOptions.retryStrategy, "function");
  assert.equal(typeof cluster.options.clusterRetryStrategy, "function");
  assert.equal(cluster.options.clusterRetryStrategy(1), 1000);
  assert.equal(cluster.options.clusterRetryStrategy(50), 20000);

  const sentinel = buildRedisDescriptor(
    normalizeQueueConfig({
      name: "prod",
      deployment: "sentinel",
      sentinels: "sentinel-a:26379",
      sentinelMasterName: "mymaster",
    }),
    "producer",
  );
  assert.equal(typeof sentinel.options.sentinelRetryStrategy, "function");
  assert.equal(sentinel.options.sentinelRetryStrategy(1), 1000);
  assert.equal(sentinel.options.sentinelRetryStrategy(50), 20000);
});

// K4: the default host, port, pool size and connect timeout; the Docker-assigned fixture port means no live test reaches the defaults.
test("normalizePostgresConfig: every field default", () => {
  const config = normalizePostgresConfig({ name: "q" }, {});

  assert.equal(config.backend, "postgres");
  assert.equal(config.queueName, "q");
  assert.deepEqual(config.postgres, {
    host: "localhost",
    port: 5432,
    database: undefined,
    user: undefined,
    password: undefined,
    schema: undefined,
    max: 2,
    connectionTimeoutMillis: 10000,
    migrate: true,
  });
  assert.equal(Object.hasOwn(config.postgres, "ssl"), false);
});

// K1: client certificate, key and server name; the PostgreSQL TLS fixture does not require client certificates, and the live suite (integration-postgres-tls.test.js) covers the CA and verify flag.
test("normalizePostgresConfig: ssl is built from the shared TLS fields when tls is on, absent when off", () => {
  const withTls = normalizePostgresConfig(
    {
      name: "q",
      tls: true,
      tlsRejectUnauthorized: false,
      tlsServerName: "pg.example.test",
    },
    { tlsCa: "ca-pem", tlsCert: "cert-pem", tlsKey: "key-pem" },
  );
  assert.deepEqual(withTls.postgres.ssl, {
    rejectUnauthorized: false,
    servername: "pg.example.test",
    ca: "ca-pem",
    cert: "cert-pem",
    key: "key-pem",
  });

  const withoutTls = normalizePostgresConfig({ name: "q", tls: false }, {});
  assert.equal(Object.hasOwn(withoutTls.postgres, "ssl"), false);
});

// K4: an option with no live signal on PostgreSQL (the Redis half is live: a command is rejected, not queued, while Redis is down).
test("buildBullMQOptions omits skipWaitingForReady for postgres, keeps it for redis producers", () => {
  const postgresConfig = normalizeQueueConfig({
    name: "q",
    backend: "postgres",
  });
  const postgresOptions = buildBullMQOptions(
    postgresConfig,
    {},
    undefined,
    "producer",
  );
  assert.equal(Object.hasOwn(postgresOptions, "skipWaitingForReady"), false);

  const redisConfig = normalizeQueueConfig({ name: "q" });
  const redisOptions = buildBullMQOptions(
    redisConfig,
    {},
    undefined,
    "producer",
  );
  assert.equal(redisOptions.skipWaitingForReady, true);
});

// K4: the exact pool size that reaches pg; a live pool of five or of two both run jobs.
test("normalizePostgresConfig: a configured pool max reaches pg as a number", () => {
  assert.equal(
    normalizePostgresConfig({ name: "q", max: "5" }, {}).postgres.max,
    5,
  );
  assert.equal(
    normalizePostgresConfig({ name: "q", max: "" }, {}).postgres.max,
    2,
  );
});
