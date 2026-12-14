"use strict";

// Flow builders for the real Node-RED harness (test/helpers/node-red.js).
// Node-RED treats a node without x/y as a config node, and a Catch node needs a tab, so flow()
// puts every flow node on one tab with x/y. Config nodes (bullmq-queue-server) stay at top level.

const TAB = "tab";

function flow(...nodes) {
  return [
    { id: TAB, type: "tab", label: "test" },
    ...nodes
      .flat()
      .map((node) =>
        node.type === "bullmq-queue-server"
          ? node
          : { x: 100, y: 100, z: TAB, ...node },
      ),
  ];
}

// complete: "true" sends the whole msg; the harness decodes it from the /comms JSON text.
function debug(id) {
  return {
    id,
    type: "debug",
    active: true,
    tosidebar: true,
    complete: "true",
    wires: [],
  };
}

// Injects msg.payload (any JSON value; undefined sends no payload), optional msg.topic, and
// any further JSON properties from `extra` (for example { cmd: "add" }).
function inject(id, payload, wires, topic, extra = {}) {
  const props = [];
  if (payload !== undefined) {
    props.push({ p: "payload", v: JSON.stringify(payload), vt: "json" });
  }
  if (topic !== undefined) {
    props.push({ p: "topic", v: String(topic), vt: "str" });
  }
  for (const [p, v] of Object.entries(extra)) {
    if (v === undefined) continue;
    props.push({ p, v: JSON.stringify(v), vt: "json" });
  }
  return { id, type: "inject", props, once: false, wires: [wires] };
}

// Dynamic input: `nr.send(id, msg)` POSTs a JSON object to /in/<id> and the flow continues with
// exactly that object as the message, so a test can send values it computed at run time (a
// jobId, bull.ackId, msg.cmd). The reply is sent at once, before the flow runs: observe the
// result through a debug node. Reuse of `id` across tests is safe only with a fresh deploy.
function httpIn(id, wires) {
  return [
    {
      id,
      type: "http in",
      url: `/in/${id}`,
      method: "post",
      wires: [[`${id}-reply`, `${id}-msg`]],
    },
    { id: `${id}-reply`, type: "http response", statusCode: "204", wires: [] },
    {
      id: `${id}-msg`,
      type: "function",
      outputs: 1,
      func: "return msg.payload;",
      wires: [wires],
    },
  ];
}

// A fence for logFence() in test/helpers/live.js: POST { payload: token } to /in/<id>. The
// Function node writes the warn-level line "fence:<token>" (never an error line) on stdout and
// sends the token to a Debug node over /comms, one marker on each stream.
function fence(id) {
  return [
    ...httpIn(id, [`${id}-warn`]),
    {
      id: `${id}-warn`,
      type: "function",
      outputs: 1,
      func: 'node.warn("fence:" + msg.payload);\nreturn msg;',
      wires: [[`${id}-debug`]],
    },
    debug(`${id}-debug`),
  ];
}

function catchNode(id, scope, wires) {
  return { id, type: "catch", scope, uncaught: false, wires: [wires] };
}

function complete(id, scope, wires) {
  return { id, type: "complete", scope, wires: [wires] };
}

// A Function node that runs `body` with `assert` (node:assert/strict) and `msg`, then sends
// { ok: true } or { ok: false, detail } on. Exact reply shapes are checked here, inside the
// runtime, because the Debug node re-encodes values. deepStrictEqual against a literal fails
// across the Function node's VM realm: compare element by element.
function check(id, body, wires) {
  return {
    id,
    type: "function",
    outputs: 1,
    libs: [{ var: "assert", module: "node:assert/strict" }],
    func: `try {\n${body}\nreturn { payload: { ok: true } };\n} catch (err) {\nreturn { payload: { ok: false, detail: err.message } };\n}`,
    wires: [wires],
  };
}

module.exports = {
  catchNode,
  check,
  complete,
  debug,
  fence,
  flow,
  httpIn,
  inject,
};
