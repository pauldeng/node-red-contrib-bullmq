"use strict";

const assert = require("node:assert/strict");
const { once } = require("node:events");
const { fork } = require("node:child_process");
const path = require("node:path");

const { childEnv } = require("./node-red");

// Runs test/helpers/shutdown-child.js in its own process and requires that it closes its nodes and then
// exits by itself with code 0. `until(child, signal)` drives the case; the child's `close` event ends the wait.
async function runExitChild(mode, { port, onStdio, until }) {
  const child = fork(
    path.join(__dirname, "shutdown-child.js"),
    [String(port), mode],
    {
      // The allowlist keeps developer credentials out of a child that NODE_DEBUG could print.
      env: childEnv(),
      stdio: ["ignore", "pipe", "inherit", "ipc"],
    },
  );
  let output = "";
  child.stdout.on("data", (chunk) => {
    output += chunk;
  });
  // One deadline bounds both the setup (`until`) and the exit wait. Both promises are settled together,
  // so neither can reject unhandled after cleanup. A failed setup kills the child so its exit wait ends.
  const signal = AbortSignal.timeout(30000);
  // "close" comes after stdout has ended, so the CLOSED marker cannot be missed.
  const closed = once(child, "close", { signal });
  const driven = (async () => {
    try {
      await until(child, signal);
    } catch (err) {
      child.kill("SIGKILL");
      throw err;
    }
  })();
  try {
    const [driveResult, closeResult] = await Promise.allSettled([
      driven,
      closed,
    ]);
    if (driveResult.status === "rejected") {
      throw driveResult.reason;
    }
    if (closeResult.status === "rejected") {
      throw closeResult.reason;
    }
    const [code, exitSignal] = closeResult.value;
    assert.equal(exitSignal, null, "the process must exit on its own");
    assert.equal(code, 0);
    assert.match(output, /CLOSED/);
  } finally {
    child.kill("SIGKILL");
    onStdio?.();
  }
}

module.exports = { runExitChild };
