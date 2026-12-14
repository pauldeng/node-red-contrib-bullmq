const assert = require("node:assert/strict");
const { execFileSync } = require("node:child_process");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");

const repoRoot = path.join(__dirname, "..");
const productionFiles = [
  "bull-queue.js",
  "lib/acknowledgements.js",
  "lib/commands.js",
  "lib/connections.js",
  "lib/scheduler.js",
  "lib/serialization.js",
];

// K3: a repository rule on source style and test hygiene, not runtime logic.
test("production Node.js code uses async/await instead of direct promise construction or chaining", () => {
  for (const file of productionFiles) {
    const source = fs.readFileSync(path.join(repoRoot, file), "utf8");
    assert.doesNotMatch(
      source,
      /\bnew\s+Promise\b/,
      `${file} constructs a Promise`,
    );
    assert.doesNotMatch(
      source,
      /\bPromise\.(?!all\b|race\b)/,
      `${file} calls a Promise combinator other than all/race`,
    );
    assert.doesNotMatch(source, /\.then\s*\(/, `${file} chains .then()`);
    assert.doesNotMatch(source, /\.catch\s*\(/, `${file} chains .catch()`);
  }
});

// A failing equality assert on a live BullMQ object (Job, Queue, Worker) makes node:assert
// inspect it, with its Queue and Redis client, and run a diff on that text. On a long-lived
// queue the diff used gigabytes of memory in seconds and an out-of-memory kill ended the
// whole session. Tests compare ids, states, or serialized fields instead.
const LIVE_READ = String.raw`await\s+[\w.()]+\.(?:getJob|getJobs|getWaiting|getDelayed|getActive|getCompleted|getFailed|getPrioritized|getWaitingChildren)\(`;
const EQUALITY = String.raw`assert\.(?:equal|strictEqual|notEqual|notStrictEqual|deepEqual|deepStrictEqual|notDeepEqual|notDeepStrictEqual)\(`;

// Returns the equality asserts in `source` whose operand is a live read, either directly or
// through a variable or array element that a live read initialized. Object destructuring
// takes fields (id, name, ...), which are plain values, so it is not tracked.
function liveEqualityAsserts(source) {
  const found = [];
  // `assert.equal(await q.getJob(id), ...)`, or the read in parentheses used whole or by
  // index: `assert.equal((await q.getWaiting())[0], ...)`. `(await ...).delay` is allowed.
  const direct = new RegExp(
    String.raw`${EQUALITY}\s*(?:${LIVE_READ}|\(\s*${LIVE_READ}[^()]*\)\)(?:\[[^\]]*\])?\s*[,)])`,
  );
  if (direct.test(source)) {
    found.push("direct read");
  }
  const binding = new RegExp(
    String.raw`(?:const|let|var)\s+(\w+|\[[^\]]*\])\s*=\s*${LIVE_READ}`,
    "g",
  );
  for (const [, target] of source.matchAll(binding)) {
    for (const name of target.match(/\w+/g)) {
      // The name, or one element of it (`jobs[0]`), as a whole first or later operand:
      // `assert.equal(job,` or `, job)`. Property reads such as `job.id` are allowed.
      const operand = new RegExp(
        String.raw`${EQUALITY}\s*${name}(?:\[[^\]]*\])?\s*[,)]|${EQUALITY}[^;]*?,\s*${name}(?:\[[^\]]*\])?\s*[,)]`,
      );
      if (operand.test(source)) {
        found.push(name);
      }
    }
  }
  return found;
}

// K3: a repository rule on source style and test hygiene, not runtime logic.
test("the live-object guard finds direct reads and variables, and allows identity checks", () => {
  const read = "await queue.getJob(id)";
  assert.deepEqual(liveEqualityAsserts(`assert.equal(${read}, undefined);`), [
    "direct read",
  ]);
  assert.deepEqual(
    liveEqualityAsserts(`const job = ${read};\nassert.equal(job, undefined);`),
    ["job"],
  );
  assert.deepEqual(
    liveEqualityAsserts(
      `let job = ${read};\nassert.deepEqual(undefined, job);`,
    ),
    ["job"],
  );
  assert.deepEqual(
    liveEqualityAsserts(
      "const [first] = await queue.getJobs([]);\nassert.equal(first, undefined);",
    ),
    ["first"],
  );
  assert.deepEqual(
    liveEqualityAsserts(
      "assert.equal(await server.getQueue().getJob(id), undefined);",
    ),
    ["direct read"],
  );
  assert.deepEqual(
    liveEqualityAsserts(
      "const job = await server.getQueue().getJob(id);\nassert.equal(job, undefined);",
    ),
    ["job"],
  );
  assert.deepEqual(
    liveEqualityAsserts(
      "assert.equal((await producer.getWaiting())[0], undefined);",
    ),
    ["direct read"],
  );
  assert.deepEqual(
    liveEqualityAsserts(
      'assert.equal((await producer.getJob("a")).delay, 5);\nassert.equal((await producer.getWaiting())[0]?.id, "a");',
    ),
    [],
  );
  assert.deepEqual(
    liveEqualityAsserts(
      "const waiting = await producer.getWaiting();\nassert.equal(waiting[0], undefined);",
    ),
    ["waiting"],
  );
  assert.deepEqual(
    liveEqualityAsserts(
      'const waiting = await producer.getWaiting();\nassert.equal(waiting[0]?.id, "a");\nassert.equal(waiting.length, 0);',
    ),
    [],
  );
  assert.deepEqual(
    liveEqualityAsserts(
      `const { id, name } = ${read};\nassert.equal(id, "1");\nassert.equal(name, "a");`,
    ),
    [],
  );
  assert.deepEqual(
    liveEqualityAsserts(
      `const job = ${read};\nassert.ok(job === undefined);\nassert.equal(job.name, "a");\nassert.equal(job?.id, "1");`,
    ),
    [],
  );
});

// K3: a repository rule on source style and test hygiene, not runtime logic.
test("tests never pass a live BullMQ object to an equality assert", () => {
  const testDir = path.join(repoRoot, "test");
  for (const name of fs.readdirSync(testDir)) {
    if (!name.endsWith(".js") || name === "async-style.test.js") continue;
    const source = fs.readFileSync(path.join(testDir, name), "utf8");
    assert.deepEqual(
      liveEqualityAsserts(source),
      [],
      `test/${name} asserts on a live BullMQ object`,
    );
  }
});

// The skill's checker gates the whole tree: no promise chains or constructions, no sleeps.
// K3: a repository rule on source style and test hygiene, not runtime logic.
test("the async-style checker reports no violations", () => {
  const run = () =>
    execFileSync(
      process.execPath,
      [
        "scripts/check-async-style.mjs",
        "bull-queue.js",
        "lib",
        "test",
        "scripts",
      ],
      { cwd: repoRoot, encoding: "utf8", stdio: "pipe" },
    );
  assert.doesNotThrow(run);
});
