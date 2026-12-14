const assert = require("node:assert/strict");
const { EventEmitter } = require("node:events");
const test = require("node:test");

const registerBullMQNodes = require("../bull-queue");

// The bullmq flow input handler with a fake config node and a fake FlowProducer: the options
// that reach FlowProducer.add are the observable result of withFlowJobDefaults.
async function addThroughFlowNode(retention, payload, flowopts) {
  const added = [];
  const server = {
    config: { defaultJobOptions: retention },
    createFlowProducer() {
      return Object.assign(new EventEmitter(), {
        async waitUntilReady() {},
        async add(tree, options) {
          added.push(options);
          return { job: { id: "1" } };
        },
      });
    },
  };
  const RED = {
    nodes: {
      createNode(node) {
        Object.setPrototypeOf(node, EventEmitter.prototype);
        EventEmitter.call(node);
        node.status = () => {};
        node.error = () => {};
        node.send = () => {};
      },
      getNode: () => server,
      registerType() {},
    },
  };
  let FlowNode;
  RED.nodes.registerType = (type, constructor) => {
    if (type === "bullmq flow") FlowNode = constructor;
  };
  registerBullMQNodes(RED);
  const node = {};
  FlowNode.call(node, { queue: "queue" });
  const [handler] = node.listeners("input");
  await handler.call(node, { payload, flowopts }, undefined, (err) => {
    assert.equal(err, undefined);
  });
  return added[0];
}

// K3: the merged queuesOptions of a big tree in one queue is computed once per queue, not once per job.
test("flow tree defaults: many jobs in one queue merge once, and caller values win", async () => {
  let copies = 0;
  const retention = { removeOnComplete: true, attempts: 1 };
  // A spread reads each enumerable property once, so this counts how often the defaults are copied.
  Object.defineProperty(retention, "probe", {
    enumerable: true,
    get() {
      copies++;
      return "p";
    },
  });
  const children = Array.from({ length: 50 }, (_, i) => ({
    name: `a${i}`,
    queueName: "a",
  }));
  children.push({ name: "b0", queueName: "b" }, { name: "none" });
  const options = await addThroughFlowNode(
    retention,
    { name: "root", queueName: "a", children },
    {
      queuesOptions: {
        a: { concurrency: 3, defaultJobOptions: { attempts: 7 } },
      },
      other: 1,
    },
  );
  assert.deepEqual(JSON.parse(JSON.stringify(options)), {
    other: 1,
    queuesOptions: {
      a: {
        concurrency: 3,
        defaultJobOptions: {
          removeOnComplete: true,
          attempts: 7,
          probe: "p",
        },
      },
      b: {
        defaultJobOptions: { removeOnComplete: true, attempts: 1, probe: "p" },
      },
    },
  });
  assert.equal(copies, 2, "one copy of the defaults for each queue name");
});

// K3: the queue name is read once for each job, so the check and the merge use the same value.
test("flow tree defaults: a job's queueName is read once", async () => {
  let reads = 0;
  const root = {
    name: "root",
    get queueName() {
      reads++;
      return "a";
    },
  };
  await addThroughFlowNode({ attempts: 1 }, root, undefined);
  assert.equal(reads, 1);
});
