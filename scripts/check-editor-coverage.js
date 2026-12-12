"use strict";

// Reports V8 coverage of the six <script type="text/javascript"> registration bodies in
// bull-queue.html and FAILS when the report is missing or any body is not found in it.
// Input: the JSON files the Playwright spec writes to coverage/editor-raw. No percentage gate.
const fs = require("node:fs");
const path = require("node:path");

const ROOT = path.resolve(__dirname, "..");
const HTML = path.join(ROOT, "bull-queue.html");
const DATA_DIR = path.join(ROOT, "coverage", "editor-raw");
const SCRIPT_COUNT = 6;

function scriptBodies(html) {
  const bodies = [
    ...html.matchAll(/<script type="text\/javascript">([\s\S]*?)<\/script>/g),
  ].map((m) => m[1]);
  if (bodies.length !== SCRIPT_COUNT) {
    throw new Error(
      `bull-queue.html has ${bodies.length} script bodies, expected ${SCRIPT_COUNT}`,
    );
  }
  return bodies;
}

// One flag per character of the source: covered by any V8 range with count > 0. Ranges are
// nested, so apply the longest first and let the inner ones override.
function coveredChars(entry) {
  const mask = new Uint8Array(entry.source.length);
  const ranges = (entry.functions || []).flatMap((fn) => fn.ranges || []);
  // Equal lengths: the uncovered range goes last, so it wins.
  ranges.sort(
    (a, b) =>
      b.endOffset - b.startOffset - (a.endOffset - a.startOffset) ||
      (b.count > 0) - (a.count > 0),
  );
  for (const r of ranges) {
    mask.fill(r.count > 0 ? 1 : 0, r.startOffset, r.endOffset);
  }
  return mask;
}

// Returns [{ index, lines, covered }] per script body, merged over all page runs.
// Throws when there is no entry or a body is missing from every entry.
function checkEditorCoverage(entries, html) {
  const bodies = scriptBodies(html);
  if (entries.length === 0) {
    throw new Error(
      "editor coverage report is empty: was coverage collection on?",
    );
  }
  return bodies.map((body, index) => {
    const lines = body.split("\n").map(() => false);
    const present = body.split("\n").map((line) => line.trim() !== "");
    let found = false;
    for (const entry of entries) {
      const at = entry.source ? entry.source.indexOf(body) : -1;
      // An entry with no ranges is not coverage data for this body.
      const hasRanges = (entry.functions || []).some(
        (fn) => fn.ranges?.length > 0,
      );
      if (at < 0 || !hasRanges) {
        continue;
      }
      found = true;
      const mask = coveredChars(entry);
      let offset = at;
      body.split("\n").forEach((line, i) => {
        const first = line.search(/\S/);
        if (first >= 0 && mask[offset + first]) {
          lines[i] = true;
        }
        offset += line.length + 1;
      });
    }
    if (!found) {
      throw new Error(
        `script body ${index + 1} not found in the editor coverage`,
      );
    }
    return {
      index: index + 1,
      lines: present.filter(Boolean).length,
      covered: lines.filter(Boolean).length,
    };
  });
}

function main() {
  const files = fs.existsSync(DATA_DIR)
    ? fs.readdirSync(DATA_DIR).filter((name) => name.endsWith(".json"))
    : [];
  const entries = files.flatMap((name) =>
    JSON.parse(fs.readFileSync(path.join(DATA_DIR, name), "utf8")),
  );
  const result = checkEditorCoverage(entries, fs.readFileSync(HTML, "utf8"));
  console.log(`Editor coverage of bull-queue.html (${files.length} page runs)`);
  for (const { index, lines, covered } of result) {
    const percent = lines ? ((covered / lines) * 100).toFixed(1) : "100.0";
    console.log(`  script ${index}: ${percent} % lines (${covered}/${lines})`);
  }
}

if (require.main === module) {
  try {
    main();
  } catch (err) {
    console.error(err.message);
    process.exitCode = 1;
  }
}

module.exports = { checkEditorCoverage, DATA_DIR };
