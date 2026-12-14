// Integration tests on the real Node-RED harness (test/helpers/node-red.js): a child process
// observed through the admin API and /comms. Opt in with BULLMQ_INTEGRATION=1, like
// test/integration-standalone.test.js, which runs on the same harness.
const assert = require("node:assert/strict");
const fs = require("node:fs/promises");
const path = require("node:path");
const test = require("node:test");

const { debug, flow, inject } = require("./helpers/flows");
const { childEnv, startNodeRed } = require("./helpers/node-red");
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

test("childEnv keeps only the allowlisted names, so no connection setting or secret reaches a child", () => {
  const env = childEnv({
    PATH: "/bin",
    NODE_V8_COVERAGE: "/tmp/coverage",
    XDG_CACHE_HOME: "/tmp/cache",
    PGSSLMODE: "require",
    BULLMQ_PASSWORD: "a",
    BULLMQ_HOST: "h",
    MEMORYDB_ENDPOINT: "e",
    DB_PASSWORD: "b",
    api_token: "c",
    MY_SECRET_KEY: "d",
    OPENAI_API_KEY: "e",
    AWS_CREDENTIALS_FILE: "f",
    DATABASE_URL: "postgres://u:p@h/db",
    REDIS_URL: "redis://:p@h",
    DEBUG: "ioredis:*",
    NODE_DEBUG: "child_process",
  });
  assert.deepEqual(env, {
    PATH: "/bin",
    NODE_V8_COVERAGE: "/tmp/coverage",
    XDG_CACHE_HOME: "/tmp/cache",
  });
});

test(
  "deploy sends credentials in the top-level map, so no flow file holds a credential value",
  { skip: enabled ? false : "set BULLMQ_INTEGRATION=1 to run", timeout: 60000 },
  async () => {
    const secret = "harness-secret-value-7f3a";
    const nr = await startNodeRed();
    try {
      await nr.deploy(
        flow({
          id: "queue",
          type: "bullmq-queue-server",
          name: "credcasts",
          address: "127.0.0.1",
          port: "1",
          credentials: { password: secret },
        }),
      );
      // Node-RED has stored the flows by now; neither stored file may hold the value.
      for (const file of ["flows.json", "flows_cred.json"]) {
        const text = await fs.readFile(path.join(nr.userDir, file), "utf8");
        assert.ok(!text.includes(secret), `${file} must not hold the password`);
      }
    } finally {
      await nr.stop();
    }
  },
);
