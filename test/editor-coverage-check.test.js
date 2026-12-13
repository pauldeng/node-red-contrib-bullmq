// Proves that the editor coverage check fails when collection is off, and passes when on.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");

const { checkEditorCoverage } = require("../scripts/check-editor-coverage");

const html = fs.readFileSync(
  path.join(__dirname, "..", "bull-queue.html"),
  "utf8",
);
const bodies = [
  ...html.matchAll(/<script type="text\/javascript">([\s\S]*?)<\/script>/g),
].map((m) => m[1]);
const covering = (source) => ({
  source,
  functions: [
    { ranges: [{ startOffset: 0, endOffset: source.length, count: 1 }] },
  ],
});

// K3: a contract on a repository script (scripts/check-editor-coverage.js), not runtime logic.
test("editor coverage check fails with no report entries", () => {
  assert.throws(() => checkEditorCoverage([], html), /empty/);
});

// K3: a contract on a repository script (scripts/check-editor-coverage.js), not runtime logic.
test("editor coverage check fails when a script body is missing from the report", () => {
  const entries = bodies.slice(1).map(covering);
  assert.throws(
    () => checkEditorCoverage(entries, html),
    /script body 1 not found/,
  );
  assert.throws(
    () => checkEditorCoverage([covering("var unrelated = 1;")], html),
    /not found/,
  );
});

// K3: a contract on a repository script (scripts/check-editor-coverage.js), not runtime logic.
test("editor coverage check reports every script when all are present", () => {
  const result = checkEditorCoverage(bodies.map(covering), html);
  assert.equal(result.length, 6);
  for (const { lines, covered } of result) {
    assert.equal(covered, lines);
  }
});

// K3: a contract on a repository script (scripts/check-editor-coverage.js), not runtime logic.
test("a nested uncovered range lowers the reported coverage", () => {
  const [first, ...rest] = bodies;
  const half = first.indexOf("\n", Math.floor(first.length / 2));
  const entry = {
    source: first,
    functions: [
      {
        ranges: [
          { startOffset: half, endOffset: first.length, count: 0 },
          { startOffset: 0, endOffset: first.length, count: 1 },
        ],
      },
    ],
  };
  const result = checkEditorCoverage([entry, ...rest.map(covering)], html);
  assert.ok(result[0].covered > 0);
  assert.ok(result[0].covered < result[0].lines);
});

// K3: a contract on a repository script (scripts/check-editor-coverage.js), not runtime logic.
test("coverage from separate page runs is merged per script", () => {
  const [first, ...rest] = bodies;
  const half = first.indexOf("\n", Math.floor(first.length / 2));
  const run = (start, end) => ({
    source: first,
    functions: [
      {
        ranges: [
          { startOffset: 0, endOffset: first.length, count: 0 },
          { startOffset: start, endOffset: end, count: 1 },
        ],
      },
    ],
  });
  const [firstHalf] = checkEditorCoverage(
    [run(0, half), ...rest.map(covering)],
    html,
  );
  const [merged] = checkEditorCoverage(
    [run(0, half), run(half, first.length), ...rest.map(covering)],
    html,
  );
  assert.ok(firstHalf.covered < merged.covered);
  assert.equal(merged.covered, merged.lines);
});

// K3: a contract on a repository script (scripts/check-editor-coverage.js), not runtime logic.
test("an entry without ranges does not count as coverage", () => {
  const [first, ...rest] = bodies;
  assert.throws(
    () =>
      checkEditorCoverage(
        [{ source: first, functions: [] }, ...rest.map(covering)],
        html,
      ),
    /script body 1 not found/,
  );
});
