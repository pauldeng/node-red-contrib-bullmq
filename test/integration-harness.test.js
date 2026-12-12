// Integration tests on the real Node-RED harness (test/helpers/node-red.js): a child process
// observed through the admin API and /comms. Opt in with BULLMQ_INTEGRATION=1, like
// test/integration-standalone.test.js, which still runs on node-red-node-test-helper.
const assert = require("node:assert/strict");
const test = require("node:test");

const { debug, flow, inject } = require("./helpers/flows");
const { startNodeRed } = require("./helpers/node-red");
const { ADAPTERS } = require("./helpers/stores");

const enabled = process.env.BULLMQ_INTEGRATION === "1";

for (const adapter of ADAPTERS) {
  test(
    `${adapter.name}: manual acknowledgement completes a BullMQ job through bullmq job`,
    {
      skip: enabled ? adapter.unavailable() : "set BULLMQ_INTEGRATION=1 to run",
    },
    async () => {
      const store = await adapter.start();
      let nr;
      try {
        nr = await startNodeRed();
        await nr.deploy(
          flow(
            {
              ...adapter.queueConfig("queue", "manualcasts", store),
              credentials: adapter.credentials(store).queue,
            },
            // The job is kept after completion so that its final state can be read.
            inject("go", "manual ack payload", ["cmd"], undefined, {
              cmd: "add",
            }),
            {
              id: "cmd",
              type: "bullmq cmd",
              queue: "queue",
              wires: [["cmd-out"]],
            },
            debug("cmd-out"),
            {
              id: "run",
              type: "bullmq run",
              queue: "queue",
              completionMode: "manual",
              ackTimeout: 300000,
              concurrency: 1,
              wires: [["complete"]],
            },
            {
              id: "complete",
              type: "bullmq job",
              action: "complete",
              wires: [["job-out"]],
            },
            debug("job-out"),
          ),
        );
        await nr.inject("go");

        const added = await nr.waitFor("debug", (d) => d.id === "cmd-out");
        assert.equal(added.data.msg.payload.name, "default");
        const completed = await nr.waitFor("debug", (d) => d.id === "job-out");
        assert.equal(completed.data.msg.payload, "manual ack payload");
        const jobId = added.data.msg.payload.id;
        assert.equal(completed.data.msg.bull.jobId, jobId);

        // bullmq job sends its output before BullMQ stores the completion. A
        // graceful stop waits for the active job, and an acknowledgement that is
        // not settled fails the job on close. So after stop() the store state
        // proves that the complete action reached BullMQ.
        await nr.stop();
        const inspector = adapter.inspectorQueue("manualcasts", store);
        inspector.on("error", () => {});
        try {
          assert.equal(await inspector.getJobState(jobId), "completed");
        } finally {
          await inspector.close();
        }
      } finally {
        try {
          await nr?.stop();
        } finally {
          await store.stop();
        }
      }
    },
  );
}
