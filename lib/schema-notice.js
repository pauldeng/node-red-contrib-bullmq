"use strict";

const { LATEST_SCHEMA_VERSION, quoteSchemaName } = require("bullmq");

// BullMQ exports only LATEST_SCHEMA_VERSION. The migration names (used to say what an old schema
// lacks) are read from the one internal module that lists them. test/schema-notice.test.js fails
// if a BullMQ upgrade moves it; at run time a miss only drops the names, never the notice.
let MIGRATIONS = [];
try {
  ({ MIGRATIONS } = require("bullmq/dist/cjs/postgres/migrations"));
} catch {
  // names unavailable
}

const nameOf = (version) =>
  MIGRATIONS.find((m) => m.version === version)?.name ?? `version ${version}`;

// What an operator loses without a migration, for the migrations whose effect is known. Any
// other missing migration is named only.
const EFFECTS = {
  5: "a bullmq flow parent can be released before all its children finish",
  6: "deduplication.reschedule does nothing",
  13: "getJobs can select incorrect jobs when you request a range of waiting or active jobs in ascending order",
};

const GUIDE_URL = "https://docs.bullmq.io/guide/postgresql#migrations";

// BullMQ reads the ledger while it starts (assertSchemaCompatibility) but throws the version away,
// so the version is read again here: one short read-only transaction through pool.query(), which
// owns the checkout, the client's error listener and the release (it destroys a client after an
// error, node_modules/pg-pool/index.js, query()). Bounds, so the read never outlives a node's
// close (POSTGRES_CLOSE_MS in bull-queue.js is 11 s): lock_timeout 2 s, so a maintenance
// transaction holding a lock on the ledger does not stall the read; statement_timeout 5 s, a
// ceiling on the read itself; and pg's client side query_timeout 6 s, for a network that drops
// silently so no server side timer can answer.
const QUERY_TIMEOUT_MS = 6000;

// Returns the warning text when the schema is older than the migrations this BullMQ ships, else
// undefined. Never throws: a missing ledger (42P01) is BullMQ's own "schema not initialized"
// error, and a timeout or any other failure is reported by BullMQ's own paths, so there is
// nothing to add here. `onSkip(err)` lets the caller log the skipped check at debug level.
async function oldSchemaNotice(
  pool,
  schema,
  { queryTimeoutMs = QUERY_TIMEOUT_MS, onSkip } = {},
) {
  let applied;
  try {
    // No parameters: the simple protocol allows several statements, and one failing statement
    // fails the whole string. The result is one entry per statement; the SELECT is the fourth.
    const results = await pool.query({
      text:
        "BEGIN READ ONLY; SET LOCAL lock_timeout = '2s'; SET LOCAL statement_timeout = '5s'; " +
        `SELECT version, name FROM ${quoteSchemaName(schema)}.migration ORDER BY version DESC LIMIT 1; COMMIT`,
      query_timeout: queryTimeoutMs,
    });
    applied = results[3].rows[0];
  } catch (err) {
    onSkip?.(err);
    return undefined;
  }
  if (!applied || applied.version >= LATEST_SCHEMA_VERSION) {
    return undefined;
  }
  const missing = MIGRATIONS.filter((m) => m.version > applied.version)
    .map((m) =>
      EFFECTS[m.version] ? `${m.name} (${EFFECTS[m.version]})` : m.name,
    )
    .join(", ");
  return (
    `PostgreSQL schema "${schema}" is at migration ${applied.name}, but this BullMQ ships up to ${nameOf(LATEST_SCHEMA_VERSION)}. ` +
    `It is missing fixes and features${missing ? `: ${missing}` : ""}. ` +
    `To migrate, turn Migrations on once in the queue configuration node, or run runMigrations(client, "${schema}") from the bullmq package, with a pg client of a user that can change the schema. ` +
    `See ${GUIDE_URL}`
  );
}

module.exports = { oldSchemaNotice };
