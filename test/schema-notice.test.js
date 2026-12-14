// The old-schema notice: pure function against a fake pool (no socket), plus the contract with
// the one BullMQ internal it reads. The notice text, its effects and its fix are asserted live in
// test/integration-postgres.test.js and test/playwright/ui.spec.js.
const assert = require("node:assert/strict");
const test = require("node:test");

const { LATEST_SCHEMA_VERSION } = require("bullmq");
const { MIGRATIONS } = require("bullmq/dist/cjs/postgres/migrations");
const { oldSchemaNotice } = require("../lib/schema-notice");

// A pool whose query() answers the multi-statement ledger read like pg does: one result per
// statement (BEGIN, SET, SET, SELECT, COMMIT). `rowOrError` is the ledger row, or an Error to throw.
function fakePool(rowOrError) {
  const pool = {
    calls: [],
    async query(config) {
      pool.calls.push(config);
      if (rowOrError instanceof Error) {
        throw rowOrError;
      }
      return [{}, {}, {}, { rows: rowOrError ? [rowOrError] : [] }, {}];
    },
  };
  return pool;
}

// K3: a contract on the dependency; MIGRATIONS is not part of BullMQ's public API (only LATEST_SCHEMA_VERSION is). If a BullMQ
// upgrade moves or reshapes it, this fails first and says what to fix in lib/schema-notice.js.
test("BullMQ still ships its migration list where lib/schema-notice.js reads it", () => {
  assert.ok(Array.isArray(MIGRATIONS) && MIGRATIONS.length > 0);
  assert.equal(MIGRATIONS.at(-1).version, LATEST_SCHEMA_VERSION);
  for (const m of MIGRATIONS) {
    assert.match(m.name, /^\d{4}_\w+$/);
    assert.equal(Number(m.name.slice(0, 4)), m.version);
  }
});

// K4: the exact options forwarded to pg. A healthy live server shows none of them: removing
// query_timeout or the server side deadlines changes nothing until a connection stalls.
test("the ledger read is one read-only, parameter-free transaction with server and client deadlines", async () => {
  const pool = fakePool({ version: 4, name: "0004_relay" });
  await oldSchemaNotice(pool, "orders");
  assert.equal(pool.calls.length, 1);
  const [call] = pool.calls;
  assert.equal(call.values, undefined);
  assert.ok(call.query_timeout > 0);
  assert.match(
    call.text,
    /^BEGIN READ ONLY; SET LOCAL lock_timeout = '2s'; SET LOCAL statement_timeout = '5s'; SELECT version, name FROM "orders"\.migration ORDER BY version DESC LIMIT 1; COMMIT$/,
  );
});

// K2: BullMQ's own readiness rejects an empty or missing ledger before this check runs, so no live
// schema reaches those two branches; the up-to-date case is live in test/integration-postgres.test.js.
test("an up-to-date or newer schema, an empty ledger and a missing ledger give no notice", async () => {
  const latest = MIGRATIONS.at(-1);
  assert.equal(await oldSchemaNotice(fakePool(latest), "s"), undefined);
  assert.equal(
    await oldSchemaNotice(
      fakePool({ version: latest.version + 1, name: "9999_future" }),
      "s",
    ),
    undefined,
  );
  assert.equal(await oldSchemaNotice(fakePool(undefined), "s"), undefined);
  const missing = Object.assign(new Error("no table"), { code: "42P01" });
  assert.equal(await oldSchemaNotice(fakePool(missing), "s"), undefined);
});

// K2: a query timeout and a schema name that sends nothing are visible only on a fake pool; the lock
// timeout is live ("a locked migration ledger does not hang the old-schema check").
test("a lock timeout, a query timeout or a bad schema name gives no notice and never throws", async () => {
  for (const err of [
    Object.assign(new Error("lock timeout"), { code: "55P03" }),
    new Error("Query read timeout"),
  ]) {
    const skipped = [];
    assert.equal(
      await oldSchemaNotice(fakePool(err), "s", {
        onSkip: (e) => skipped.push(e),
      }),
      undefined,
    );
    assert.deepEqual(skipped, [err]);
  }
  const pool = fakePool({ version: 4, name: "0004_relay" });
  assert.equal(await oldSchemaNotice(pool, 'bad"name'), undefined);
  assert.equal(pool.calls.length, 0, "an invalid schema name sends nothing");
});
