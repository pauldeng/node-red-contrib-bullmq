// PostgreSQL backend wiring. The factory positions, the owner tracking and release, and the
// shared pool config of the four resources are proved live, on both backends and against a real
// PostgreSQL container: the "owners each hold their own connections" test in
// test/integration-standalone.test.js and the "all use the one configured schema" test in
// test/integration-postgres.test.js.
//
// Kept, both K4 (wiring that a live store cannot show reliably):
// - BullMQ ignores `prefix` on PostgreSQL, so a stale Redis prefix that leaked into the options
//   would change nothing a store can show. The test pins the options this package hands to
//   BullMQ instead.
// - A stray Redis createConnection on the PostgreSQL path would only show live as a refused
//   connection to the default Redis port, which a local Redis or a firewall hides. The test
//   counts calls on a fake pool that opens no socket.

const { EventEmitter } = require("node:events");
const test = require("node:test");
const assert = require("node:assert/strict");

const registerBullMQNodes = require("../bull-queue");

const {
  buildBullMQOptions,
  normalizePostgresConfig,
} = require("../lib/connections");

// K4: the options handed to BullMQ; a stale prefix changes nothing a store can show.
test("prefix is not passed on the postgres path even when a switched flow still carries one", () => {
  // A flow switched from Redis to PostgreSQL keeps its stale `prefix` field
  // in the saved JSON (PLAN-postgresql-backend.md, "two backends, one config
  // object"). normalizePostgresConfig must not surface it, and
  // buildBullMQOptions -- the same helper every one of the four factories
  // calls -- must not add a prefix option from it either.
  const config = normalizePostgresConfig(
    { name: "pgcasts", address: "127.0.0.1", prefix: "{bull}" },
    {},
  );
  assert.equal(
    Object.prototype.hasOwnProperty.call(config, "prefix"),
    false,
    "normalizePostgresConfig must not surface the stale Redis-only field",
  );

  const options = buildBullMQOptions(
    config,
    config.postgres,
    undefined,
    "producer",
  );
  assert.equal(
    Object.prototype.hasOwnProperty.call(options, "prefix"),
    false,
    "postgres BullMQ options must never carry a prefix",
  );
  assert.equal(options.connection, config.postgres);
});

// isPgPool() in BullMQ only checks that connect/query/end are functions, so this stands in for
// the pool and no socket is ever opened: connect() throws before any I/O.
class FakePgPool extends EventEmitter {
  connect() {
    throw new Error("no live database in this unit test");
  }
  query() {
    throw new Error("no live database in this unit test");
  }
  async end() {}
}

// K4: a stray Redis connection is hidden by a local Redis; a fake pool counts the calls.
test("the postgres path never calls createConnection for any of the four owners", async () => {
  const registered = new Map();
  registerBullMQNodes({
    nodes: {
      createNode(node) {
        Object.setPrototypeOf(node, EventEmitter.prototype);
        EventEmitter.call(node);
        node.id = "node-under-test";
        node.status = () => {};
        node.error = () => {};
      },
      getNode: () => null,
      registerType: (type, constructor) => registered.set(type, constructor),
    },
  });
  const node = {};
  registered.get("bullmq-queue-server").call(node, {
    backend: "postgres",
    name: "pgcasts",
    address: "127.0.0.1",
    database: "bullmq",
    username: "bullmq",
    max: "1",
    migrate: false,
  });
  node.config.postgres = new FakePgPool();
  let calls = 0;
  node.createConnection = () => {
    calls += 1;
    throw new Error("must not create a Redis connection on the postgres path");
  };

  // Build the owners inside the try, so a throwing constructor still closes the ones already
  // built. QueueEvents starts running at once against the fake pool, so its error listener is
  // attached before the next owner is built.
  const owners = [];
  try {
    owners.push(node.getQueue());
    owners.push(node.createWorker(async () => {}, { autorun: false }));
    const events = node.createQueueEvents();
    events.on("error", () => {});
    owners.push(events);
    owners.push(node.createFlowProducer());
    assert.equal(calls, 0);
  } finally {
    for (const owner of owners) {
      try {
        await owner.close();
      } catch {
        // teardown only: the fake pool rejects every operation
      }
    }
  }
});
