"use strict";

// Real-UI end-to-end tests: the editor is driven as a user does (palette, mouse, dialogs, the
// Import dialog, Deploy, the Inject button), and results are read from the debug sidebar and the
// node status, then confirmed in a real Redis or PostgreSQL container started by
// start-node-red.js. Rules: no sleeps and no polling of the page, only auto-waiting locators and
// expect(). The only wait loop is the server-side read of the store (see eventsLive).
const { randomBytes } = require("node:crypto");
const fs = require("node:fs");
const { setTimeout: delay } = require("node:timers/promises");
const { expect, test } = require("@playwright/test");

const { flow, inject } = require("../helpers/flows");
const {
  ADAPTERS,
  buildSchemaAt,
  postgresClient,
} = require("../helpers/stores");

// Screenshots for a human to review, only when UI_SCREENSHOT_DIR is set (never in CI). Every
// password input is masked. `snap(step)` is set per test and writes
// <backend>-<case>-<NN>-<step>.png.
let snap = async () => {};
function snapper(page, prefix) {
  const dir = process.env.UI_SCREENSHOT_DIR;
  let count = 0;
  return async (step) => {
    if (!dir) {
      return;
    }
    fs.mkdirSync(dir, { recursive: true });
    // Toasts cover the canvas; only the deploy toast is part of the evidence.
    await page.evaluate((hide) => {
      document.querySelectorAll(".red-ui-notification").forEach((n) => {
        n.style.visibility = hide ? "hidden" : "";
      });
    }, step !== "deployed");
    await page.screenshot({
      path: `${dir}/${prefix}-${String(++count).padStart(2, "0")}-${step}.png`,
      mask: [page.locator('input[type="password"]')],
    });
  };
}

const uid = () => randomBytes(3).toString("hex");

// The stores' ports come from the port file (no credentials); the PostgreSQL password from the
// mode 0600 file that start-node-red.js wrote for Docker (POSTGRES_PASSWORD=<value>).
function storeOf(adapter) {
  const ports = JSON.parse(
    fs.readFileSync(`${process.env.PLAYWRIGHT_RUN_DIR}/ports.json`),
  );
  if (adapter.name === "redis") {
    return ports.redis;
  }
  const line = fs.readFileSync(
    `${process.env.PLAYWRIGHT_RUN_DIR}/postgres.env`,
    "utf8",
  );
  return {
    ...ports.postgres,
    password: line.trim().split("=").slice(1).join("="),
  };
}

test.beforeEach(async ({ request }) => {
  // Only this run's Node-RED is reset: another instance on the port would not send the token.
  const probe = await request.get("/settings");
  expect(
    probe.headers()["x-run-token"] === process.env.PLAYWRIGHT_RUN_TOKEN,
    "the server on the port is not this run's Node-RED",
  ).toBe(true);
  // No flow, worker or credential of an earlier test survives.
  const reset = await request.post("/flows", {
    data: [],
    headers: { "Node-RED-Deployment-Type": "full" },
  });
  expect(reset.ok()).toBe(true);
});

async function openEditor(page) {
  await page.goto("/");
  await expect(
    page.locator('.red-ui-palette-node[data-palette-type="bullmq cmd"]'),
  ).toHaveCount(1);
  await expect(page.locator("#red-ui-loading-progress")).toBeHidden();
}

const node = (page, id) => page.locator(`g.red-ui-flow-node[id="${id}"]`);
const status = (page, id) =>
  node(page, id).locator(".red-ui-flow-node-status-label");

// The Import dialog. A flow with its own tab is added whole, so nothing needs placing.
async function importFlow(page, nodes) {
  await page.locator("#red-ui-workspace-chart").click();
  await page.keyboard.press("Control+i");
  await page
    .locator("#red-ui-clipboard-dialog-import-text")
    .fill(JSON.stringify(nodes));
  // The editor validates the text on keyup or paste, and fill sends neither. Its check on
  // opening can run before the fill and leave Import disabled.
  await page
    .locator("#red-ui-clipboard-dialog-import-text")
    .dispatchEvent("keyup");
  await page.locator("#red-ui-clipboard-dialog-ok").click();
  // The imported tab opens in the background.
  await page.locator("#red-ui-workspace-tabs li", { hasText: "test" }).click();
  // The "Imported" toast covers the top of the canvas. Close it, so a later click on a node
  // cannot land on it.
  const imported = page.locator(".red-ui-notification", {
    hasText: "Imported:",
  });
  await imported.click();
  await expect(imported).toHaveCount(0);
  await snap("imported-flow");
}

// The config node dialog, open on a new or an existing config node.
async function fillConfig(page, adapter, name, { schema, migrate } = {}) {
  const store = storeOf(adapter);
  const tab = (label) =>
    page.locator("#bullmq-config-tabs a").filter({ hasText: label }).click();
  await page.locator("#node-config-input-name").fill(name);
  if (adapter.name === "postgres") {
    await page.locator("#node-config-input-backend").selectOption("postgres");
  }
  await page.locator("#node-config-input-address").fill("127.0.0.1");
  await page.locator("#node-config-input-port").fill(String(store.port));
  if (adapter.name === "postgres") {
    await page.locator("#node-config-input-database").fill(store.database);
    await tab("Security");
    await page.locator("#node-config-input-username").fill(store.user);
    await page.locator("#node-config-input-password").fill(store.password);
    if (schema || migrate !== undefined) {
      await tab("Advanced");
    }
    if (schema) {
      await page.locator("#node-config-input-schema").fill(schema);
    }
    if (migrate !== undefined) {
      await page.locator("#node-config-input-migrate").setChecked(migrate);
    }
  }
  await snap("config-dialog");
  await page.locator("#node-config-dialog-ok").click();
  await expect(page.locator("#node-config-dialog-ok")).toHaveCount(0);
}

// Node-RED detects a double-click itself and opens the editor only when the second press comes
// at least 1 ms after the first (`clickElapsed > 0`). Playwright's default double-click can send
// both presses in the same millisecond on a fast runner, which only selects the node.
const DOUBLE_CLICK = { delay: 10 };

// Opens a node's dialog, then its queue's config dialog (the pencil of an existing config node,
// the plus of a node that has none), fills it, and closes both.
async function configure(page, adapter, target, name, options, add = false) {
  await target.dblclick(DOUBLE_CLICK);
  await page
    .locator(add ? "#node-input-btn-queue-add" : "#node-input-btn-queue-edit")
    .click();
  await fillConfig(page, adapter, name, options);
  await page.locator("#node-dialog-ok").click();
  await expect(page.locator("#node-dialog-ok")).toHaveCount(0);
}

async function deploy(page) {
  const deployed = page.locator(".red-ui-notification", {
    hasText: "Successfully deployed",
  });
  // The notice of an earlier deploy must be gone, so the one seen is this deploy's own.
  await expect(deployed).toHaveCount(0);
  await page.locator("#red-ui-header-button-deploy").click();
  await expect(deployed).toBeVisible();
  await snap("deployed");
  // The toast slides down over the top of the canvas for 300 ms. Close it, so a later click on
  // a node cannot land on it.
  await deployed.click();
  await expect(deployed).toHaveCount(0);
}

async function openDebugSidebar(page) {
  await page.locator("#red-ui-workspace-chart").click();
  await page.keyboard.press("Control+g");
  await page.keyboard.press("d");
}

const clickInject = (target) =>
  target.locator(".red-ui-flow-node-button-button").click();

// One entry of the debug sidebar: the Debug node's name, and a text it shows.
const debugEntry = (page, name, text) =>
  page
    .locator(".red-ui-debug-msg", { hasText: `node: ${name}` })
    .filter({ hasText: text });

// Drags a palette node onto the canvas with the mouse, and waits for it to arrive.
async function dropFromPalette(page, type, x, y) {
  const nodes = page.locator("g.red-ui-flow-node");
  const before = await nodes.count();
  const entry = page.locator(
    `.red-ui-palette-node[data-palette-type="${type}"]`,
  );
  await entry.scrollIntoViewIfNeeded();
  const palette = await entry.boundingBox();
  const canvas = await page.locator("#red-ui-workspace-chart").boundingBox();
  await page.mouse.move(
    palette.x + palette.width / 2,
    palette.y + palette.height / 2,
  );
  await page.mouse.down();
  await page.mouse.move(canvas.x + x, canvas.y + y, { steps: 10 });
  await page.mouse.up();
  await expect(nodes).toHaveCount(before + 1);
}

// Wires an output port to an input port with the mouse.
async function wire(page, from, to) {
  const out = await from
    .locator(".red-ui-flow-port-output .red-ui-flow-port")
    .boundingBox();
  const input = await to
    .locator(".red-ui-flow-port-input .red-ui-flow-port")
    .boundingBox();
  await page.mouse.move(out.x + out.width / 2, out.y + out.height / 2);
  await page.mouse.down();
  await page.mouse.move(input.x + input.width / 2, input.y + input.height / 2, {
    steps: 10,
  });
  await page.mouse.up();
}

// Edits the node just dropped (it is the selected one): its name, then `edit(page)`.
async function editSelected(page, name, edit) {
  await page.locator("g.red-ui-flow-node-selected").dblclick(DOUBLE_CLICK);
  await page.locator("#node-input-name").fill(name);
  await edit?.();
  await page.locator("#node-dialog-ok").click();
  await expect(page.locator("#node-dialog-ok")).toHaveCount(0);
}

// A row of an Inject dialog's property list: `msg.<name> = <value>`, a string or JSON.
async function setProperty(page, index, name, type, value) {
  const row = page.locator("#node-input-property-container > li").nth(index);
  const [property, content] = await row
    .locator(".red-ui-typedInput-container")
    .all();
  await property.locator("input.red-ui-typedInput-input").fill(name);
  await content.locator(".red-ui-typedInput-type-select").click();
  await page
    .locator(".red-ui-typedInput-options:visible")
    .getByRole("link", { name: type, exact: true })
    .click();
  await content.locator("input.red-ui-typedInput-input").fill(value);
}

// Flow builders. Every node has a position, so the buttons of the Inject nodes do not overlap.
const queueNode = (name) => ({
  id: "queue",
  type: "bullmq-queue-server",
  name,
});
const sidebar = (id, complete, x, y) => ({
  id,
  type: "debug",
  name: id,
  active: true,
  tosidebar: true,
  complete,
  targetType: "msg",
  x,
  y,
  wires: [],
});
// An Inject node whose button sends `fields` (msg.cmd and its arguments).
const sender = (id, fields, x, y, wires = ["cmd"]) => ({
  ...inject(id, undefined, wires, undefined, fields),
  name: id,
  repeat: "",
  crontab: "",
  x,
  y,
});
const cmdNode = (x, y, wires = []) => ({
  id: "cmd",
  type: "bullmq cmd",
  queue: "queue",
  x,
  y,
  wires: [wires],
});
const runNode = (completionMode, x, y, wires) => ({
  id: "run",
  type: "bullmq run",
  queue: "queue",
  completionMode,
  ackTimeout: 300000,
  concurrency: 1,
  maxStartedAttempts: 100,
  x,
  y,
  wires: [wires],
});
const eventsNode = (events, x, y, wires) => ({
  id: "events",
  type: "bullmq events",
  queue: "queue",
  events,
  x,
  y,
  wires: [wires],
});

// Resolves once the server shows the events node's subscription reading: a QueueEvents misses
// every event added before that.
async function eventsLive(adapter, store, queue) {
  const observer = await adapter.eventsObserver(store);
  const deadline = AbortSignal.timeout(10000);
  try {
    while (!(await observer.isLive(queue))) {
      deadline.throwIfAborted();
      // allow-timer: the protocol has no event for "the blocking read reached the server", so
      // read the server's own view of it every 100 ms, up to the deadline above
      await delay(100, undefined, { signal: deadline });
    }
  } finally {
    await observer.close();
  }
}

// Imports the flow, fills the queue's config dialog from the first node's dialog, and deploys.
async function deployFlow(page, adapter, queue, nodes, options) {
  await openEditor(page);
  await importFlow(page, flow(queueNode(queue), ...nodes));
  await configure(page, adapter, node(page, "cmd"), queue, options);
  await deploy(page);
  await openDebugSidebar(page);
}

// Palette-built flows for the scheduler and delayed-job tests. Every node is dropped from the
// palette and named and filled in its own dialog; nothing is imported.
const labeled = (page, name) =>
  page.locator("g.red-ui-flow-node", { hasText: name });

async function place(page, type, name, x, y, edit) {
  await dropFromPalette(page, type, x, y);
  await editSelected(page, name, edit);
  return labeled(page, name);
}

// A string is a string property, anything else a JSON one.
async function injectFields(page, fields) {
  for (const [i, [name, value]] of Object.entries(fields).entries()) {
    if (i >= 2) {
      await page.locator('button[title="add an item"]').click();
    }
    const text = typeof value === "string";
    await setProperty(
      page,
      i,
      name,
      text ? "string" : "JSON",
      text ? value : JSON.stringify(value),
    );
  }
}

// A Debug node that shows `expr` (a msg property) of the messages it receives.
const showing = (page, expr) => async () => {
  await page
    .locator("#dialog-form .form-row", {
      has: page.locator("#node-input-typed-complete"),
    })
    .locator("input.red-ui-typedInput-input")
    .fill(expr);
};

// Builds, wires and deploys: one Inject per entry of `sends` ({ name: fields }) into a bullmq
// cmd node; one Debug node per entry of `replies` ({ name: msg property it shows }) on its
// output. With `run`, a bullmq run node in that mode feeds the Debug node "worker out" (showing
// `worker`). With `catcher` ({ name: expression }), a Catch node feeds one Debug node per entry.
// `extra(ctx)` may add more nodes before the deploy. Ends with the sidebar open.
async function buildFlow(
  page,
  adapter,
  queue,
  { sends, replies, run, worker, catcher, extra },
) {
  await openEditor(page);
  const buttons = {};
  let y = 60;
  for (const [name, fields] of Object.entries(sends)) {
    buttons[name] = await place(page, "inject", name, 250, y, () =>
      injectFields(page, fields),
    );
    y += 90;
  }
  const cmd = await place(page, "bullmq cmd", "queue cmd", 550, 60);
  await configure(page, adapter, cmd, queue, {}, true);
  let ry = 60;
  const debugFrom = async (from, name, expr, x, at) => {
    const target = await place(page, "debug", name, x, at, showing(page, expr));
    await wire(page, from, target);
  };
  for (const [name, expr] of Object.entries(replies)) {
    await debugFrom(cmd, name, expr, 850, ry);
    ry += 60;
  }
  for (const button of Object.values(buttons)) {
    await wire(page, button, cmd);
  }
  const ctx = { buttons, cmd, y: Math.max(y, ry) + 40 };
  if (run) {
    ctx.run = await place(
      page,
      "bullmq run",
      "worker run",
      550,
      ctx.y,
      async () => {
        await page.locator("#node-input-queue").selectOption({ label: queue });
        await page.locator("#node-input-completionMode").selectOption(run);
      },
    );
    await debugFrom(ctx.run, "worker out", worker, 850, ctx.y);
  }
  if (catcher) {
    const catchNode = await place(page, "catch", "catch all", 550, ctx.y + 100);
    let cy = ctx.y + 100;
    for (const [name, expr] of Object.entries(catcher)) {
      await debugFrom(catchNode, name, expr, 850, cy);
      cy += 60;
    }
  }
  await extra?.(ctx);
  await snap("wired-flow");
  await deploy(page);
  await openDebugSidebar(page);
  await expect(cmd.locator(".red-ui-flow-node-status-label")).toHaveText(
    "connected",
  );
  if (run) {
    await expect(ctx.run.locator(".red-ui-flow-node-status-label")).toHaveText(
      "connected",
    );
  }
  return ctx;
}

// A numeric entry of the debug sidebar: the Debug node's name, and the number it shows.
const debugNumber = (page, name, value) =>
  page.locator(".red-ui-debug-msg", { hasText: `node: ${name}` }).filter({
    has: page.locator(".red-ui-debug-msg-type-number", {
      hasText: new RegExp(`^${value}$`),
    }),
  });

// Palette-built scheduler and delayed-job tests: dropping, naming and wiring a dozen nodes, a
// deploy, and a few seconds of deliveries.
const SCHEDULER_MS = 45000;

for (const adapter of ADAPTERS) {
  const b = adapter.name;
  // One queue and one job id per test. `stateOf(jobId)` reads a job's state from the store
  // through an inspector that is built on first use, after the UI has deployed and shown its
  // first result: a PostgreSQL inspector migrates, and must not prepare the schema before the
  // deployed flow has. Only the state string is returned: a failing assert on a live Job would
  // print the Job.
  const scenario = (name, options, body) =>
    test(`${b} UI: ${name}`, options, async ({ page, request }) => {
      snap = snapper(
        page,
        `${b}-${name
          .toLowerCase()
          .replace(/[^a-z0-9]+/g, "-")
          .slice(0, 40)}`,
      );
      const queue = `ui${uid()}`;
      const store = storeOf(adapter);
      let inspector;
      const queueOf = () =>
        (inspector ??= adapter.inspectorQueue(queue, store));
      const stateOf = async (jobId) => {
        const job = await queueOf().getJob(jobId);
        return job === undefined ? "missing" : await job.getState();
      };
      try {
        await body({
          page,
          request,
          queue,
          store,
          stateOf,
          queueOf,
          jobId: `job-${uid()}`,
        });
      } finally {
        await inspector?.close();
      }
    });

  scenario(
    "cmd adds a job and getJob reads it, built with palette drag and mouse wiring",
    {},
    async ({ page, queue, stateOf, jobId }) => {
      const data = `data-${uid()}`;
      await openEditor(page);
      const addJob = await place(page, "inject", "add job", 300, 60, () =>
        injectFields(page, {
          payload: data,
          cmd: "add",
          jobopts: { jobId },
        }),
      );
      const getJob = await place(page, "inject", "get job", 300, 200, () =>
        injectFields(page, { jobId, cmd: "getJob" }),
      );
      const cmd = await place(page, "bullmq cmd", "queue cmd", 550, 130);
      await configure(page, adapter, cmd, queue, {}, true);
      const reply = await place(page, "debug", "reply", 800, 130);
      await wire(page, addJob, cmd);
      await wire(page, getJob, cmd);
      await wire(page, cmd, reply);
      await snap("wired-flow");
      await deploy(page);
      await openDebugSidebar(page);
      await expect(cmd.locator(".red-ui-flow-node-status-label")).toHaveText(
        "connected",
      );
      await snap("status");
      await clickInject(addJob);
      await expect(debugEntry(page, "reply", jobId)).toHaveCount(1);
      await clickInject(getJob);
      await expect(debugEntry(page, "reply", jobId)).toHaveCount(2);
      // Expanded, each reply shows the job data: a getJob reply that held only the id would not.
      for (const entry of await debugEntry(page, "reply", jobId).all()) {
        await entry.locator(".red-ui-debug-msg-object-handle").first().click();
        await entry
          .locator(".red-ui-debug-msg-row", {
            has: page.locator(".red-ui-debug-msg-object-key", {
              hasText: /^data$/,
            }),
          })
          .last()
          .locator(".red-ui-debug-msg-object-handle")
          .click();
      }
      await expect(debugEntry(page, "reply", data)).toHaveCount(2);
      await snap("result");
      expect(await stateOf(jobId)).toBe("waiting");
    },
  );

  scenario(
    "run in manual mode completes a job through bullmq job",
    { tag: "@smoke" },
    async ({ page, queue, store, stateOf, jobId }) => {
      await deployFlow(page, adapter, queue, [
        sender(
          "add job",
          {
            cmd: "add",
            jobData: { payload: "hello" },
            jobopts: { jobId, removeOnComplete: false },
          },
          100,
          60,
        ),
        sender("job state", { cmd: "getJobState", jobId }, 100, 120),
        cmdNode(300, 60, ["added"]),
        sidebar("added", "payload", 500, 60),
        runNode("manual", 300, 160, ["job", "worker"]),
        sidebar("worker", "payload", 500, 160),
        {
          id: "job",
          type: "bullmq job",
          action: "complete",
          x: 500,
          y: 220,
          wires: [["done"]],
        },
        sidebar("done", "payload", 700, 220),
        eventsNode("completed", 300, 300, ["finished"]),
        sidebar("finished", "payload.jobId", 500, 300),
      ]);
      await expect(status(page, "cmd")).toHaveText("connected");
      await expect(status(page, "run")).toHaveText("connected");
      await expect(status(page, "events")).toHaveText("connected");
      await snap("status");
      await eventsLive(adapter, store, queue);
      await clickInject(node(page, "add job"));
      await expect(debugEntry(page, "added", jobId)).toBeVisible();
      await expect(debugEntry(page, "worker", "hello")).toBeVisible();
      await expect(debugEntry(page, "done", "hello")).toBeVisible();
      // The job's own completed event: BullMQ has committed the completion, so the state read
      // below cannot still say "active". The editor then shows the job completed (a bullmq cmd
      // getJobState reply), and the store agrees.
      await expect(debugEntry(page, "finished", jobId)).toBeVisible();
      await clickInject(node(page, "job state"));
      await expect(debugEntry(page, "added", '"completed"')).toBeVisible();
      await snap("result");
      expect(await stateOf(jobId)).toBe("completed");
    },
  );

  scenario(
    "run in immediate mode completes a job",
    {},
    async ({ page, queue, store, stateOf, jobId }) => {
      await deployFlow(page, adapter, queue, [
        sender(
          "add job",
          {
            cmd: "add",
            jobData: { payload: "now" },
            jobopts: { jobId, removeOnComplete: false },
          },
          100,
          60,
        ),
        cmdNode(300, 60),
        runNode("immediate", 300, 160, ["worker"]),
        sidebar("worker", "payload", 500, 160),
        eventsNode("completed", 300, 260, ["finished"]),
        sidebar("finished", "payload.jobId", 500, 260),
      ]);
      await expect(status(page, "events")).toHaveText("connected");
      await expect(status(page, "run")).toHaveText("connected");
      await snap("status");
      await eventsLive(adapter, store, queue);
      await clickInject(node(page, "add job"));
      await expect(debugEntry(page, "worker", "now")).toBeVisible();
      // The completed event is the worker's own report that the job is done.
      await expect(debugEntry(page, "finished", jobId)).toBeVisible();
      await snap("result");
      expect(await stateOf(jobId)).toBe("completed");
    },
  );

  scenario(
    "events node outputs an added job once its subscription is live",
    {},
    async ({ page, queue, store, stateOf, jobId }) => {
      await deployFlow(page, adapter, queue, [
        sender(
          "add job",
          { cmd: "add", jobData: { payload: "x" }, jobopts: { jobId } },
          100,
          60,
        ),
        cmdNode(300, 60),
        eventsNode("added", 300, 160, ["event", "type"]),
        sidebar("event", "payload.jobId", 500, 160),
        sidebar("type", "topic", 500, 220),
      ]);
      await expect(status(page, "events")).toHaveText("connected");
      await snap("status");
      await eventsLive(adapter, store, queue);
      await clickInject(node(page, "add job"));
      await expect(debugEntry(page, "event", jobId)).toBeVisible();
      // msg.topic is the event type: a regression to another event would show it here.
      await expect(debugEntry(page, "type", '"added"')).toBeVisible();
      await snap("result");
      expect(await stateOf(jobId)).toBe("waiting");
    },
  );

  scenario(
    "flow adds a parent and a child job",
    {},
    async ({ page, queue, stateOf, jobId }) => {
      const child = `${jobId}-child`;
      await deployFlow(page, adapter, queue, [
        {
          ...inject(
            "add tree",
            {
              name: "parent",
              queueName: queue,
              data: { payload: "p" },
              opts: { jobId },
              children: [
                {
                  name: "child",
                  queueName: queue,
                  data: { payload: "c" },
                  opts: { jobId: child },
                },
              ],
            },
            ["tree"],
          ),
          name: "add tree",
          repeat: "",
          crontab: "",
          x: 100,
          y: 60,
        },
        cmdNode(300, 160),
        {
          id: "tree",
          type: "bullmq flow",
          queue: "queue",
          x: 300,
          y: 60,
          wires: [["created"]],
        },
        sidebar("created", "payload.children[0].job.name", 500, 60),
      ]);
      await expect(status(page, "tree")).toHaveText("connected");
      await snap("status");
      await clickInject(node(page, "add tree"));
      await expect(debugEntry(page, "created", "child")).toBeVisible();
      await snap("result");
      expect(await stateOf(jobId)).toBe("waiting-children");
      expect(await stateOf(child)).toBe("waiting");
    },
  );

  scenario(
    "redeploy keeps the queue working",
    {},
    async ({ page, request, queue, store, stateOf, jobId }) => {
      const second = `${jobId}-2`;
      const add = (payload, id) =>
        sender(
          `add ${payload}`,
          {
            cmd: "add",
            jobData: { payload },
            jobopts: { jobId: id, removeOnComplete: false },
          },
          100,
          payload === "first" ? 60 : 160,
        );
      await deployFlow(page, adapter, queue, [
        add("first", jobId),
        add("second", second),
        cmdNode(300, 100),
        runNode("immediate", 300, 220, ["worker"]),
        sidebar("worker", "payload", 500, 220),
        eventsNode("completed", 300, 320, ["finished"]),
        sidebar("finished", "payload.jobId", 500, 320),
      ]);
      await expect(status(page, "run")).toHaveText("connected");
      await expect(status(page, "events")).toHaveText("connected");
      await snap("status");
      await eventsLive(adapter, store, queue);
      await clickInject(node(page, "add first"));
      await expect(debugEntry(page, "worker", "first")).toBeVisible();

      // A change to the worker node and a second deploy: the worker is closed and recreated.
      await node(page, "run").dblclick(DOUBLE_CLICK);
      await page.locator("#node-input-name").fill("worker v2");
      await page.locator("#node-input-concurrency").fill("2");
      await page.locator("#node-dialog-ok").click();
      await deploy(page);
      // The second deploy itself reached the runtime: only it holds the new name.
      const deployed = await (await request.get("/flows")).json();
      expect(deployed.find((n) => n.id === "run")?.name).toBe("worker v2");
      await expect(status(page, "run")).toHaveText("connected");
      // The events node was recreated too: its new subscription must be reading first.
      await expect(status(page, "events")).toHaveText("connected");
      await eventsLive(adapter, store, queue);
      await snap("status");
      await clickInject(node(page, "add second"));
      await expect(debugEntry(page, "worker", "second")).toBeVisible();
      await expect(debugEntry(page, "finished", second)).toBeVisible();
      await snap("result");
      expect(await stateOf(second)).toBe("completed");
    },
  );

  scenario(
    "Export of the deployed flow contains the config node and omits the password",
    {},
    async ({ page, queue, store }) => {
      await deployFlow(page, adapter, queue, [cmdNode(300, 60)]);
      await expect(status(page, "cmd")).toHaveText("connected");
      await snap("status");
      await page.keyboard.press("Control+e");
      // The formatted JSON of the flow, on the JSON tab: the text the checks below read is the
      // text the screenshot shows (the textarea is the editor's own backing store).
      await page.locator("#red-ui-clipboard-dialog-export-fmt-full").click();
      await page
        .locator(
          "#red-ui-tab-red-ui-clipboard-dialog-export-tab-clipboard-json",
        )
        .click();
      const json = page.locator("#red-ui-clipboard-dialog-export-text");
      await expect(json).toHaveValue(/"type": "bullmq-queue-server"/);
      const text = await json.inputValue();
      let exported = [];
      try {
        exported = JSON.parse(text);
      } catch {
        // the count below fails
      }
      expect(
        exported.filter(
          (n) => n.type === "bullmq-queue-server" && n.name === queue,
        ).length,
        "the export holds the config node once",
      ).toBe(1);
      expect(text.includes("credentials"), "the export has credentials").toBe(
        false,
      );
      expect(
        store.password !== undefined && text.includes(store.password),
        "the export contains the password",
      ).toBe(false);
      // Scroll the config node's entry to the top of the text, so the shot shows all of it.
      await json.evaluate((el) => {
        const lines = el.value.split("\n");
        const at = lines.findIndex((l) => l.includes('"bullmq-queue-server"'));
        el.scrollTop = ((at - 1) * el.scrollHeight) / lines.length;
      });
      await snap("export");
      // The config node is the last entry: its remaining fields (and no password) at the end.
      await json.evaluate((el) => (el.scrollTop = el.scrollHeight));
      await snap("export-end");
    },
  );

  // Scheduler and delayed-job cases. Each case drives the editor only: the nodes come from the
  // palette, the Inject nodes carry msg.cmd and its fields from their own dialogs, and the
  // results are read from the debug sidebar and confirmed in the store.
  const uniq = () => ({ tag: `t-${uid()}`, id: `s-${uid()}` });
  const workerSays = (page, text) => debugEntry(page, "worker out", text);
  const every = (data, extra) => ({
    repeat: { every: 500, ...extra },
    template: { name: "tick", data: { payload: data } },
  });

  scenario(
    "scheduler upsert delivers successive jobs with the template data",
    { tag: "@smoke", timeout: SCHEDULER_MS },
    async ({ page, queue, queueOf }) => {
      const { tag, id } = uniq();
      const { buttons } = await buildFlow(page, adapter, queue, {
        sends: {
          "upsert tick": {
            cmd: "upsertJobScheduler",
            schedulerId: id,
            ...every(tag),
          },
        },
        replies: { reply: "payload.name" },
        run: "immediate",
        worker: "payload",
      });
      await clickInject(buttons["upsert tick"]);
      await expect(debugEntry(page, "reply", "tick")).toBeVisible();
      await expect(workerSays(page, tag).nth(2)).toBeVisible();
      await snap("result");
      const q = queueOf();
      expect(await q.getJobSchedulersCount()).toBe(1);
      const scheduler = await q.getJobScheduler(id);
      expect([scheduler.every, scheduler.template.data.payload]).toEqual([
        500,
        tag,
      ]);
    },
  );

  scenario(
    "scheduler limit stops the series and getJobScheduler shows the iteration count",
    { timeout: SCHEDULER_MS },
    async ({ page, queue, queueOf }) => {
      const { tag, id } = uniq();
      const fence = `fence-${uid()}`;
      const { buttons } = await buildFlow(page, adapter, queue, {
        sends: {
          "upsert limited": {
            cmd: "upsertJobScheduler",
            schedulerId: id,
            ...every(tag, { limit: 2 }),
          },
          "get scheduler": { cmd: "getJobScheduler", schedulerId: id },
          "add fence": {
            cmd: "add",
            jobData: { payload: fence },
            jobopts: { delay: 1500 },
          },
        },
        replies: { reply: "payload.iterationCount" },
        run: "immediate",
        worker: "payload",
      });
      await clickInject(buttons["upsert limited"]);
      await expect(workerSays(page, tag).nth(1)).toBeVisible();
      // The fence is a delayed job, due 1.5 s after the second run started. A third job that a
      // missing limit would add is due 0.5 s after that run (every: 500), so it reaches the
      // worker before the fence does.
      await clickInject(buttons["add fence"]);
      await expect(workerSays(page, fence)).toBeVisible();
      await clickInject(buttons["get scheduler"]);
      await expect(
        debugNumber(page, "reply", 2),
        "getJobScheduler reports two iterations",
      ).toBeVisible();
      await snap("result");
      await expect(workerSays(page, tag)).toHaveCount(2);
      const q = queueOf();
      expect((await q.getJobScheduler(id)).iterationCount).toBe(2);
      expect(await q.getDelayedCount()).toBe(0);
    },
  );

  scenario(
    "a second upsert changes the data and the next delivery shows it",
    { timeout: SCHEDULER_MS },
    async ({ page, queue, queueOf }) => {
      const { tag, id } = uniq();
      // Not a substring of tag: the debug locators match by substring.
      const changed = tag.replace(/^t-/, "c-");
      const { buttons } = await buildFlow(page, adapter, queue, {
        sends: {
          // The same `every` in both: a template-only update. The first job runs at once; the
          // next is due 5 s later, well after the second upsert, and must carry its data.
          "upsert first": {
            cmd: "upsertJobScheduler",
            schedulerId: id,
            ...every(tag, { every: 5000 }),
          },
          "upsert second": {
            cmd: "upsertJobScheduler",
            schedulerId: id,
            ...every(changed, { every: 5000 }),
          },
        },
        replies: { reply: "payload.name" },
        run: "immediate",
        worker: "payload",
      });
      await clickInject(buttons["upsert first"]);
      await expect(workerSays(page, tag)).toHaveCount(1);
      await clickInject(buttons["upsert second"]);
      await expect(debugEntry(page, "reply", "tick")).toHaveCount(2);
      // The upsert replaced the pending job, so the first delivery after it carries the new
      // data and no old-data delivery came between. That delivery can be almost a full interval
      // away, so wait one interval plus margin for worker pickup.
      await expect(workerSays(page, changed).first()).toBeVisible({
        timeout: 10000,
      });
      await expect(workerSays(page, tag)).toHaveCount(1);
      await snap("result");
      const q = queueOf();
      expect(await q.getJobSchedulersCount()).toBe(1);
      const scheduler = await q.getJobScheduler(id);
      expect([scheduler.every, scheduler.template.data.payload]).toEqual([
        5000,
        changed,
      ]);
    },
  );

  scenario(
    "getJobSchedulers lists the schedulers",
    { timeout: SCHEDULER_MS },
    async ({ page, queue, queueOf }) => {
      const first = uniq();
      const second = uniq();
      const slow = (data) => ({
        repeat: { every: 60000 },
        template: { name: "slow", data: { payload: data } },
      });
      const { buttons } = await buildFlow(page, adapter, queue, {
        sends: {
          "upsert one": {
            cmd: "upsertJobScheduler",
            schedulerId: first.id,
            ...slow(first.tag),
          },
          "upsert two": {
            cmd: "upsertJobScheduler",
            schedulerId: second.id,
            ...slow(second.tag),
          },
          "list schedulers": { cmd: "getJobSchedulers" },
        },
        replies: {
          reply: "payload.name",
          "listed count": "payload.length",
          "listed first": "payload[0].key",
          "listed second": "payload[1].key",
        },
      });
      await clickInject(buttons["upsert one"]);
      await clickInject(buttons["upsert two"]);
      await expect(debugEntry(page, "reply", "slow")).toHaveCount(2);
      await clickInject(buttons["list schedulers"]);
      await expect(debugNumber(page, "listed count", 2)).toBeVisible();
      await expect(debugEntry(page, "listed", first.id)).toHaveCount(1);
      await expect(debugEntry(page, "listed", second.id)).toHaveCount(1);
      await snap("result");
      expect(
        (await queueOf().getJobSchedulers()).map((s) => s.key).sort(),
      ).toEqual([first.id, second.id].sort());
    },
  );

  scenario(
    "removeJobScheduler stops the deliveries",
    { timeout: SCHEDULER_MS },
    async ({ page, queue, queueOf }) => {
      const { tag, id } = uniq();
      const fence = `fence-${uid()}`;
      const { buttons } = await buildFlow(page, adapter, queue, {
        sends: {
          // The next job is due in 2 s: the removal below finds it still delayed.
          "upsert tick": {
            cmd: "upsertJobScheduler",
            schedulerId: id,
            ...every(tag, { every: 2000 }),
          },
          "remove scheduler": { cmd: "removeJobScheduler", schedulerId: id },
          "add fence": {
            cmd: "add",
            jobData: { payload: fence },
            jobopts: { delay: 2500 },
          },
        },
        replies: { reply: "payload" },
        run: "immediate",
        worker: "payload",
      });
      await clickInject(buttons["upsert tick"]);
      await expect(workerSays(page, tag)).toHaveCount(1);
      await clickInject(buttons["remove scheduler"]);
      await expect(debugEntry(page, "reply", "true")).toBeVisible();
      // The fence is due 2.5 s after the add, later than the job the scheduler could have
      // queued (every: 2000): once the fence arrives, nothing of the scheduler is coming.
      await clickInject(buttons["add fence"]);
      await expect(workerSays(page, fence)).toBeVisible();
      const q = queueOf();
      expect(await q.getJobSchedulersCount()).toBe(0);
      expect(await q.getDelayedCount()).toBe(0);
      await snap("result");
      // The removal came right after the first delivery, 2 s before the next claim, so no
      // claim overlaps it: nothing after the removal, on either backend.
      expect(await workerSays(page, tag).count()).toBe(1);
    },
  );

  scenario(
    "a cron pattern with tz shows the expected next time",
    { timeout: SCHEDULER_MS },
    async ({ page, queue, queueOf }) => {
      const { tag, id } = uniq();
      // The first 03:00:00 in Tokyo (no daylight saving) at or after the start date is
      // 2031-01-02 03:00 JST, which is 2031-01-01 18:00 UTC.
      const startDate = "2031-01-01T00:00:00Z";
      const next = Date.UTC(2031, 0, 1, 18, 0, 0);
      const { buttons } = await buildFlow(page, adapter, queue, {
        sends: {
          "upsert cron": {
            cmd: "upsertJobScheduler",
            schedulerId: id,
            repeat: { pattern: "0 0 3 * * *", tz: "Asia/Tokyo", startDate },
            template: { name: "daily", data: { payload: tag } },
          },
          "get cron": { cmd: "getJobScheduler", schedulerId: id },
        },
        replies: { reply: "payload.name", "next run": "payload.next" },
      });
      await clickInject(buttons["upsert cron"]);
      await expect(debugEntry(page, "reply", "daily")).toBeVisible();
      await clickInject(buttons["get cron"]);
      await expect(debugNumber(page, "next run", next)).toBeVisible();
      await snap("result");
      const scheduler = await queueOf().getJobScheduler(id);
      expect([scheduler.pattern, scheduler.tz, scheduler.next]).toEqual([
        "0 0 3 * * *",
        "Asia/Tokyo",
        next,
      ]);
    },
  );

  scenario(
    "a redeploy from the editor keeps the scheduler running",
    { timeout: SCHEDULER_MS },
    async ({ page, request, queue, queueOf }) => {
      const { tag, id } = uniq();
      const { buttons, run } = await buildFlow(page, adapter, queue, {
        sends: {
          "upsert tick": {
            cmd: "upsertJobScheduler",
            schedulerId: id,
            ...every(tag),
          },
        },
        replies: { reply: "payload.name" },
        run: "immediate",
        worker: "payload",
      });
      await clickInject(buttons["upsert tick"]);
      await expect(workerSays(page, tag).nth(1)).toBeVisible();
      // A change to the worker node and a second deploy: the worker is closed and recreated.
      await run.dblclick(DOUBLE_CLICK);
      await page.locator("#node-input-name").fill("worker v2");
      await page.locator("#node-dialog-ok").click();
      await deploy(page);
      const deployed = await (await request.get("/flows")).json();
      expect(deployed.some((n) => n.name === "worker v2")).toBe(true);
      await expect(
        labeled(page, "worker v2").locator(".red-ui-flow-node-status-label"),
      ).toHaveText("connected");
      // Baselines from the replacement worker's start: the scheduler's iteration count in the
      // store, then the rows shown. Two further deliveries follow with no further Inject, and at
      // least one of them started after the count was read, so the count has moved on.
      const q = queueOf();
      const iterations = (await q.getJobScheduler(id)).iterationCount;
      const before = await workerSays(page, tag).count();
      await expect(workerSays(page, tag).nth(before + 1)).toBeVisible();
      expect((await q.getJobScheduler(id)).iterationCount).toBeGreaterThan(
        iterations,
      );
      await snap("result");
      expect(await queueOf().getJobSchedulersCount()).toBe(1);
    },
  );

  scenario(
    "an invalid repeat reaches a Catch node with the error message and source",
    { timeout: SCHEDULER_MS },
    async ({ page, queue, queueOf }) => {
      const { tag, id } = uniq();
      const template = { name: "bad", data: { payload: tag } };
      const { buttons } = await buildFlow(page, adapter, queue, {
        sends: {
          "upsert v4 cron": {
            cmd: "upsertJobScheduler",
            schedulerId: id,
            repeat: { cron: "* * * * * *" },
            template,
          },
          "upsert bad pattern": {
            cmd: "upsertJobScheduler",
            schedulerId: id,
            repeat: { pattern: "not a cron" },
            template,
          },
        },
        replies: { reply: "payload.name" },
        catcher: {
          caught: "error.message",
          "error source": "error.source.name",
        },
      });
      await clickInject(buttons["upsert v4 cron"]);
      // The Catch node received the node's error: its message and the node that raised it.
      await expect(
        debugEntry(page, "caught", "repeat.pattern and repeat.tz"),
      ).toBeVisible();
      await expect(debugEntry(page, "error source", "queue cmd")).toHaveCount(
        1,
      );
      await snap("v4-cron");
      await clickInject(buttons["upsert bad pattern"]);
      // BullMQ's cron parser rejects the pattern; the message is its own, not the v4 one.
      await expect(
        debugEntry(page, "caught", "Invalid characters, got value"),
      ).toBeVisible();
      await expect(debugEntry(page, "caught", "")).toHaveCount(2);
      await expect(debugEntry(page, "error source", "queue cmd")).toHaveCount(
        2,
      );
      await snap("result");
      expect(await queueOf().getJobSchedulersCount()).toBe(0);
      await expect(debugEntry(page, "reply", "bad")).toHaveCount(0);
    },
  );

  scenario(
    "a delayed add holds the job until it is promoted",
    { tag: "@smoke", timeout: SCHEDULER_MS },
    async ({ page, queue, queueOf, stateOf, jobId }) => {
      const { tag } = uniq();
      const { buttons } = await buildFlow(page, adapter, queue, {
        sends: {
          // Due in 10 s: far beyond the UI steps below, so the job is delayed for all of them.
          "add delayed": {
            cmd: "add",
            jobData: { payload: tag },
            jobopts: { jobId, delay: 10000 },
          },
          "job state": { cmd: "getJobState", jobId },
          "list delayed": { cmd: "getDelayed" },
          "promote job": { cmd: "promoteJob", jobId },
        },
        replies: {
          added: "payload.id",
          state: "payload",
          "delayed first": "payload[0].id",
        },
        run: "immediate",
        worker: "payload",
      });
      await clickInject(buttons["add delayed"]);
      await expect(debugEntry(page, "added", jobId)).toBeVisible();
      await clickInject(buttons["job state"]);
      await expect(debugEntry(page, "state", '"delayed"')).toBeVisible();
      await clickInject(buttons["list delayed"]);
      await expect(debugEntry(page, "delayed first", jobId)).toBeVisible();
      await expect(workerSays(page, tag)).toHaveCount(0);
      expect(await stateOf(jobId)).toBe("delayed");
      // The stored delay is the one requested: an add that delays the job by another amount
      // fails here. The worker receiving a job when its delay runs out is covered by the
      // moveToDelayed case and the harness tests; promoting keeps this smoke case fast.
      expect((await queueOf().getJob(jobId)).delay).toBe(10000);
      await snap("delayed");
      // Promoting it releases it: the worker gets it long before its 10 s are up.
      await clickInject(buttons["promote job"]);
      await expect(workerSays(page, tag)).toBeVisible();
      await snap("result");
    },
  );

  scenario(
    "changeDelay and promoteJob release a delayed job early",
    { timeout: SCHEDULER_MS },
    async ({ page, queue, queueOf, jobId }) => {
      const later = `${jobId}-later`;
      const now = `${jobId}-now`;
      const delayed = (id) => ({
        cmd: "add",
        jobData: { payload: id },
        jobopts: { jobId: id, delay: 60000 },
      });
      const { buttons } = await buildFlow(page, adapter, queue, {
        sends: {
          "add later": delayed(later),
          "add now": delayed(now),
          "change delay": { cmd: "changeDelay", jobId: later, delay: 30000 },
          "promote job": { cmd: "promoteJob", jobId: now },
        },
        replies: { added: "payload.id" },
        // Manual: a delivered job stays active, so the store shows the state it was released to.
        run: "manual",
        worker: "payload",
      });
      // A job's state and its delay option, read from the store as plain values.
      const infoOf = async (id) => {
        const job = await queueOf().getJob(id);
        return { state: await job.getState(), delay: job.delay };
      };
      await clickInject(buttons["add later"]);
      await clickInject(buttons["add now"]);
      await expect(debugEntry(page, "added", later)).toBeVisible();
      await expect(debugEntry(page, "added", now)).toBeVisible();
      expect([await infoOf(later), await infoOf(now)]).toEqual([
        { state: "delayed", delay: 60000 },
        { state: "delayed", delay: 60000 },
      ]);
      await snap("both-delayed");
      // changeDelay: still delayed, now due 30 s after the command (the other job is due 60 s
      // after its add), and not released.
      await clickInject(buttons["change delay"]);
      await expect(debugEntry(page, "added", later)).toHaveCount(2);
      expect(await infoOf(later)).toEqual({ state: "delayed", delay: 30000 });
      const q = queueOf();
      expect([
        await q.getDelayedCount(Date.now() + 45000),
        await q.getDelayedCount(Date.now() + 15000),
      ]).toEqual([1, 0]);
      // promoteJob: right after the command the job is no longer delayed and its delay is 0.
      await clickInject(buttons["promote job"]);
      await expect(debugEntry(page, "added", now)).toHaveCount(2);
      const promoted = await infoOf(now);
      expect(promoted.delay).toBe(0);
      expect(["waiting", "active"]).toContain(promoted.state);
      await expect(workerSays(page, now)).toBeVisible();
      await snap("result");
      await expect(workerSays(page, later)).toHaveCount(0);
    },
  );

  scenario(
    "getDelayedCount counts with and without a timestamp",
    { timeout: SCHEDULER_MS },
    async ({ page, queue, queueOf, jobId }) => {
      // Explicit creation times, so each job's due time is an input: one is due 60 s and the
      // other 120 s after 2030-01-01T00:00:00Z. The bound lies between them, and a timestamp
      // before both is the third query.
      const created = Date.UTC(2030, 0, 1);
      const delayed = (id, delay) => ({
        cmd: "add",
        jobData: { payload: id },
        jobopts: { jobId: id, delay, timestamp: created },
      });
      const { buttons } = await buildFlow(page, adapter, queue, {
        sends: {
          "add soon": delayed(`${jobId}-soon`, 60000),
          "add late": delayed(`${jobId}-late`, 120000),
          "count all": { cmd: "getDelayedCount" },
          "count between": {
            cmd: "getDelayedCount",
            timestamp: created + 90000,
          },
          "count before": {
            cmd: "getDelayedCount",
            timestamp: created + 30000,
          },
        },
        replies: { added: "payload.id", count: "payload" },
      });
      await clickInject(buttons["add soon"]);
      await clickInject(buttons["add late"]);
      await expect(debugEntry(page, "added", jobId)).toHaveCount(2);
      await clickInject(buttons["count all"]);
      await expect(debugNumber(page, "count", 2)).toBeVisible();
      await clickInject(buttons["count between"]);
      await expect(debugNumber(page, "count", 1)).toBeVisible();
      await clickInject(buttons["count before"]);
      await expect(debugNumber(page, "count", 0)).toBeVisible();
      await snap("result");
      const q = queueOf();
      expect([
        await q.getDelayedCount(),
        await q.getDelayedCount(created + 90000),
        await q.getDelayedCount(created + 30000),
      ]).toEqual([2, 1, 0]);
    },
  );

  scenario(
    "deduplication reschedule pushes a delayed job later",
    { timeout: SCHEDULER_MS },
    async ({ page, queue, queueOf }) => {
      const { tag } = uniq();
      const dedupe = `dedupe-${uid()}`;
      const add = (delay) => ({
        cmd: "add",
        jobData: { payload: tag },
        jobopts: { delay, deduplication: { id: dedupe, reschedule: true } },
      });
      const { buttons } = await buildFlow(page, adapter, queue, {
        sends: { "add first": add(20000), "add again": add(40000) },
        replies: { added: "payload.id" },
      });
      // The single delayed job: its id and the time it is due (creation time plus delay).
      const pending = async () => {
        const jobs = await queueOf().getDelayed();
        return jobs.map((job) => ({
          id: job.id,
          due: job.timestamp + job.delay,
        }));
      };
      await clickInject(buttons["add first"]);
      await expect(debugEntry(page, "added", "")).toHaveCount(1);
      const [first, ...others] = await pending();
      expect(others).toEqual([]);
      await clickInject(buttons["add again"]);
      await expect(debugEntry(page, "added", first.id)).toHaveCount(2);
      const replied = Date.now();
      await snap("rescheduled");
      // The same job, not a second one, and now due later: by the 20 s the second add
      // asked for on top of the first.
      const [second, ...rest] = await pending();
      expect(rest).toEqual([]);
      expect(second.id).toBe(first.id);
      expect(second.due).toBeGreaterThan(first.due);
      // The cutoff is exclusive: just after the first deadline, a job still scored at that
      // deadline would count. Only a job that really moved later counts as 0 here.
      expect(await queueOf().getDelayedCount(first.due + 1)).toBe(0);
      // And not later than the second add asked for: 40 s from the add, not from the first
      // deadline.
      expect(second.due).toBeLessThanOrEqual(replied + 40000);
    },
  );

  scenario(
    "moveToDelayed in manual mode delays the job and redelivers it",
    { timeout: SCHEDULER_MS },
    async ({ page, queue, queueOf, jobId }) => {
      const { tag } = uniq();
      const { buttons } = await buildFlow(page, adapter, queue, {
        sends: {
          "add job": {
            cmd: "add",
            jobData: { payload: tag },
            jobopts: { jobId },
          },
        },
        replies: { added: "payload.id" },
        run: "manual",
        worker: "payload",
        extra: async ({ run, y }) => {
          // Only the first delivery is moved: a Switch passes the job when it has been started
          // once, so the redelivery (started twice) goes nowhere and stays active.
          const first = await place(
            page,
            "switch",
            "first start",
            500,
            y + 140,
            async () => {
              await page
                .locator("#dialog-form .form-row", {
                  has: page.locator("#node-input-property"),
                })
                .locator("input.red-ui-typedInput-input")
                .first()
                .fill("job.attemptsStarted");
              await page
                .locator("#node-input-rule-container > li")
                .first()
                .locator("input.red-ui-typedInput-input")
                .last()
                .fill("1");
            },
          );
          const setDelay = await place(
            page,
            "change",
            "set delay",
            700,
            y + 140,
            async () => {
              const row = page
                .locator("#node-input-rule-container > li")
                .first();
              const [property, value] = await row
                .locator(".red-ui-typedInput-container")
                .all();
              await property
                .locator("input.red-ui-typedInput-input")
                .fill("delay");
              await value.locator(".red-ui-typedInput-type-select").click();
              await page
                .locator(".red-ui-typedInput-options:visible")
                .getByRole("link", { name: "number", exact: true })
                .click();
              await value.locator("input.red-ui-typedInput-input").fill("5000");
            },
          );
          const mover = await place(
            page,
            "bullmq job",
            "move job",
            900,
            y + 140,
            () =>
              page.locator("#node-input-action").selectOption("moveToDelayed"),
          );
          const moved = await place(page, "debug", "moved", 1100, y + 140);
          await wire(page, run, first);
          await wire(page, first, setDelay);
          await wire(page, setDelay, mover);
          await wire(page, mover, moved);
        },
      });
      const infoOf = async () => {
        const job = await queueOf().getJob(jobId);
        return { state: await job.getState(), delay: job.delay };
      };
      await clickInject(buttons["add job"]);
      await expect(workerSays(page, tag)).toHaveCount(1);
      // The job node's output for that move: BullMQ has moved the job, so the store shows it
      // delayed by the 5 s the Change node set. Nothing can move it again before it is due.
      await expect(debugEntry(page, "moved", "true")).toHaveCount(1);
      // BullMQ reads the clock again when it stores the delay, so allow a few milliseconds.
      const moved = await infoOf();
      expect(moved.state).toBe("delayed");
      expect(moved.delay).toBeGreaterThan(4900);
      expect(moved.delay).toBeLessThanOrEqual(5000);
      await snap("delayed");
      // Due after 5 s: the redelivery, which is not moved again, so the job stays active.
      await expect(workerSays(page, tag)).toHaveCount(2, { timeout: 10000 });
      expect(await infoOf()).toMatchObject({ state: "active" });
      await expect(debugEntry(page, "moved", "true")).toHaveCount(1);
      await snap("result");
    },
  );

  if (b === "postgres") {
    scenario(
      "migrations off on a schema at 0004 warns in the debug sidebar",
      {},
      async ({ page, queue, store }) => {
        const schema = `ui_${uid()}`;
        const client = postgresClient(store);
        await client.connect();
        try {
          await buildSchemaAt(client, schema, 4);
        } finally {
          await client.end();
        }
        await deployFlow(page, adapter, queue, [cmdNode(300, 60)], {
          schema,
          migrate: false,
        });
        // The queue still runs: connected, not the failure status.
        await expect(status(page, "cmd")).toHaveText("connected");
        const warning = page
          .locator(".red-ui-debug-msg-level-30")
          .filter({ hasText: "is at migration 0004_relay" });
        await expect(warning).toHaveCount(1);
        await expect(warning).toContainText(`PostgreSQL schema "${schema}"`);
        // The sidebar shortens a long string; expanding it shows the whole text.
        await warning.locator(".red-ui-debug-msg-expandable").first().click();
        await expect(warning).toContainText("0005_flow_parent_release");
        await expect(warning).toContainText("turn Migrations on once");
        await snap("warning");
      },
    );

    scenario(
      "turning Migrations on once migrates the schema from the editor",
      {},
      async ({ page, queue, store }) => {
        const schema = `ui_${uid()}`;
        const client = postgresClient(store);
        await client.connect();
        try {
          await buildSchemaAt(client, schema, 4);
          const options = { schema, migrate: false };
          await deployFlow(
            page,
            adapter,
            queue,
            [
              sender("add job", { cmd: "add", payload: "x" }, 300, 60),
              cmdNode(550, 60, ["reply"]),
              sidebar("reply", "payload.name", 800, 60),
            ],
            options,
          );
          const warning = page
            .locator(".red-ui-debug-msg-level-30")
            .filter({ hasText: "is at migration 0004_relay" });
          await expect(warning).toHaveCount(1);

          // The first documented way: Migrations on once.
          await configure(page, adapter, node(page, "cmd"), queue, {
            schema,
            migrate: true,
          });
          await deploy(page);
          await expect(status(page, "cmd")).toHaveText("connected");
          const { rows } = await client.query(
            `SELECT count(*)::int AS n FROM "${schema}".migration`,
          );
          expect(rows[0].n).toBe(require("bullmq").LATEST_SCHEMA_VERSION);

          // Off again deploys and connects. "No warning" is proved by the harness tests, which can
          // wait for the check's debug log line; this browser run cannot read the server log.
          await configure(page, adapter, node(page, "cmd"), queue, options);
          await deploy(page);
          await expect(status(page, "cmd")).toHaveText("connected");
        } finally {
          await client.end();
        }
      },
    );

    scenario(
      "migrations off on a fresh custom schema shows the failure status",
      {},
      async ({ page, queue, store }) => {
        const schema = `ui_${uid()}`;
        await deployFlow(page, adapter, queue, [cmdNode(300, 60)], {
          schema,
          migrate: false,
        });
        await expect(status(page, "cmd")).toHaveText("disconnected");
        await snap("status");
        // Nothing migrated the schema, so it does not exist.
        const client = postgresClient(store);
        await client.connect();
        try {
          const { rowCount } = await client.query(
            "SELECT 1 FROM information_schema.schemata WHERE schema_name = $1",
            [schema],
          );
          expect(rowCount).toBe(0);
        } finally {
          await client.end();
        }
      },
    );
  }
}
