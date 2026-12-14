"use strict";

// Lists every function the package ships: bull-queue.js, lib/*.js, the six editor scripts in
// bull-queue.html, and the Function node bodies in examples/*.json (GOAL.md section 4).
// One row per function. The key is the file, the chain of enclosing function names, and the
// ordinal among the siblings (not a line number). Usage:
//   node scripts/complexity-inventory.js           print the keys
//   node scripts/complexity-inventory.js --check   fail unless docs/COMPLEXITY.md has exactly these keys
const fs = require("node:fs");
const path = require("node:path");
const acorn = require("acorn");

const ROOT = path.resolve(__dirname, "..");
const TABLE = path.join(ROOT, "docs", "COMPLEXITY.md");
const FUNCTION = /^(?:Function|ArrowFunction)(?:Declaration|Expression)$/;
const OPTIONS = { ecmaVersion: "latest", sourceType: "script" };

function nameOf(node, parent) {
  if (node.id) return node.id.name;
  if (parent.type === "VariableDeclarator" && parent.id.name)
    return parent.id.name;
  if (
    (parent.type === "MethodDefinition" || parent.type === "Property") &&
    !parent.computed
  ) {
    return parent.key.name ?? String(parent.key.value);
  }
  if (
    parent.type === "AssignmentExpression" &&
    parent.left.type === "MemberExpression"
  ) {
    return parent.left.property.name ?? "<assigned>";
  }
  return "<anon>";
}

// Depth-first walk. A function node opens a new sibling scope; its key is chain/name#ordinal.
function collect(source, prefix, rows, wrapOffset = 0) {
  const ast = acorn.parse(source, {
    ...OPTIONS,
    allowReturnOutsideFunction: true,
  });
  const visit = (node, parent, chain, siblings, classes) => {
    let nextChain = chain;
    let nextSiblings = siblings;
    let nextClasses = classes;
    if (node.type === "ClassDeclaration" || node.type === "ClassExpression") {
      nextClasses = [...classes, node.id?.name ?? "<class>"];
    }
    if (FUNCTION.test(node.type)) {
      const name = [...classes.slice(-1), nameOf(node, parent)].join(".");
      const key = `${chain}/${name}#${siblings.count++}`;
      rows.push({
        key,
        line: source.slice(0, node.start).split("\n").length - wrapOffset,
      });
      nextChain = key;
      nextSiblings = { count: 0 };
      nextClasses = [];
    }
    for (const value of Object.values(node)) {
      for (const child of Array.isArray(value) ? value : [value]) {
        if (child && typeof child.type === "string") {
          visit(child, node, nextChain, nextSiblings, nextClasses);
        }
      }
    }
  };
  visit(ast, ast, prefix, { count: 0 }, []);
}

function inventory() {
  const rows = [];
  const files = [
    "bull-queue.js",
    ...fs
      .readdirSync(path.join(ROOT, "lib"))
      .sort()
      .map((f) => `lib/${f}`),
  ];
  for (const file of files.filter((f) => f.endsWith(".js"))) {
    collect(fs.readFileSync(path.join(ROOT, file), "utf8"), file, rows);
  }
  const html = fs.readFileSync(path.join(ROOT, "bull-queue.html"), "utf8");
  const bodies = [
    ...html.matchAll(/<script type="text\/javascript">([\s\S]*?)<\/script>/g),
  ];
  if (bodies.length !== 6)
    throw new Error(
      `bull-queue.html has ${bodies.length} editor scripts, expected 6`,
    );
  bodies.forEach((m, i) =>
    collect(m[1], `bull-queue.html#script${i + 1}`, rows),
  );
  const dir = path.join(ROOT, "examples");
  for (const file of fs
    .readdirSync(dir)
    .filter((f) => f.endsWith(".json"))
    .sort()) {
    const flow = JSON.parse(fs.readFileSync(path.join(dir, file), "utf8"));
    for (const node of flow.filter((n) => n.type === "function")) {
      for (const field of ["func", "initialize", "finalize"]) {
        if (!node[field]) continue;
        // The body may have a top-level return, and func and initialize may await: wrap it in
        // a function (async, except for finalize) and count the wrapper.
        const prefix = `examples/${file}#${node.id}.${field}`;
        const wrapper = field === "finalize" ? "" : "async ";
        collect(
          `(${wrapper}function () {\n${node[field]}\n})`,
          prefix,
          rows,
          1,
        );
      }
    }
  }
  return rows;
}

function main() {
  const rows = inventory();
  const keys = rows.map((r) => r.key);
  if (new Set(keys).size !== keys.length)
    throw new Error("duplicate inventory key");
  if (!process.argv.includes("--check")) {
    for (const row of rows) console.log(row.key);
    return;
  }
  // Optional table path after --check (the test uses it with a damaged copy).
  const tablePath = process.argv[process.argv.indexOf("--check") + 1] ?? TABLE;
  // Rows are table lines outside fenced code blocks. Leading spaces and spaces inside the key
  // cell do not hide a row, so a duplicate or an extra key is still found.
  let fenced = false;
  const tableRows = [];
  for (const line of fs.readFileSync(tablePath, "utf8").split("\n")) {
    if (/^\s*(?:```|~~~)/.test(line)) {
      fenced = !fenced;
    } else if (!fenced) {
      const m = /^\s*\|\s*`\s*([^`]+?)\s*`\s*\|(.*)\|\s*$/.exec(line);
      if (m) tableRows.push(m);
    }
  }
  const documented = tableRows.map((m) => m[1]);
  // Cells after the key: time, aux space, result space, calls, size, decision.
  const emptyCells = tableRows
    .filter((m) => {
      const cells = m[2].split("|").map((c) => c.trim());
      return cells.length !== 6 || cells.slice(0, 4).some((c) => c === "");
    })
    .map((m) => m[1]);
  const documentedSet = new Set(documented);
  const keySet = new Set(keys);
  const missing = keys.filter((k) => !documentedSet.has(k));
  const extra = documented.filter((k) => !keySet.has(k));
  const duplicated = documented.filter((k, i) => documented.indexOf(k) !== i);
  if (
    missing.length ||
    extra.length ||
    duplicated.length ||
    emptyCells.length
  ) {
    console.error(
      `missing from table: ${missing.join(", ") || "none"}\nnot in inventory: ${extra.join(", ") || "none"}\nduplicated in table: ${duplicated.join(", ") || "none"}\nempty time, space, result or calls cell: ${emptyCells.join(", ") || "none"}`,
    );
    process.exitCode = 1;
  } else {
    console.log(`${keys.length} rows match`);
  }
}

main();
