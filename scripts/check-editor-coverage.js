"use strict";

// Prints V8 coverage of the <script type="text/javascript"> bodies of bull-queue.html.
// Input: the JSON files the Playwright spec writes to coverage/editor-raw. Print only: it
// always exits 0, because coverage is a report and never a gate.
const fs = require("node:fs");
const path = require("node:path");

const ROOT = path.resolve(__dirname, "..");
const HTML = path.join(ROOT, "bull-queue.html");
const DATA_DIR = path.join(ROOT, "coverage", "editor-raw");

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

function main() {
  const files = fs.existsSync(DATA_DIR)
    ? fs.readdirSync(DATA_DIR).filter((name) => name.endsWith(".json"))
    : [];
  if (files.length === 0) {
    console.log("editor coverage unavailable");
    return;
  }
  const entries = files.flatMap((name) =>
    JSON.parse(fs.readFileSync(path.join(DATA_DIR, name), "utf8")),
  );
  const html = fs.readFileSync(HTML, "utf8");
  const bodies = [
    ...html.matchAll(/<script type="text\/javascript">([\s\S]*?)<\/script>/g),
  ].map((m) => m[1]);
  console.log(`Editor coverage of bull-queue.html (${files.length} page runs)`);
  bodies.forEach((body, i) => {
    const text = body.split("\n");
    const covered = text.map(() => false);
    let matched = false;
    for (const entry of entries) {
      const at = entry.source ? entry.source.indexOf(body) : -1;
      const hasRanges = (entry.functions || []).some(
        (fn) => fn.ranges?.length > 0,
      );
      if (at < 0 || !hasRanges) {
        continue;
      }
      matched = true;
      const mask = coveredChars(entry);
      let offset = at;
      text.forEach((line, n) => {
        const first = line.search(/\S/);
        if (first >= 0 && mask[offset + first]) {
          covered[n] = true;
        }
        offset += line.length + 1;
      });
    }
    if (!matched) {
      console.log(`  script ${i + 1}: unavailable`);
      return;
    }
    const lines = text.filter((line) => line.trim() !== "").length;
    const hit = covered.filter(Boolean).length;
    const percent = lines ? ((hit / lines) * 100).toFixed(1) : "100.0";
    console.log(`  script ${i + 1}: ${percent} % lines (${hit}/${lines})`);
  });
}

try {
  main();
} catch (err) {
  console.log(`editor coverage unavailable: ${err.message}`);
}
