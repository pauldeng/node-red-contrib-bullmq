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
  await page.locator("#red-ui-clipboard-dialog-ok").click();
  // The imported tab opens in the background.
  await page.locator("#red-ui-workspace-tabs li", { hasText: "test" }).click();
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

// Opens a node's dialog, then its queue's config dialog (the pencil of an existing config node,
// the plus of a node that has none), fills it, and closes both.
async function configure(page, adapter, target, name, options, add = false) {
  await target.dblclick();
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
  await page.locator("g.red-ui-flow-node-selected").dblclick();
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
      const stateOf = async (jobId) => {
        inspector ??= adapter.inspectorQueue(queue, store);
        const job = await inspector.getJob(jobId);
        return job === undefined ? "missing" : await job.getState();
      };
      try {
        await body({
          page,
          request,
          queue,
          store,
          stateOf,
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
      await dropFromPalette(page, "inject", 300, 60);
      await editSelected(page, "add job", async () => {
        await setProperty(page, 1, "cmd", "string", "add");
        await setProperty(page, 0, "payload", "string", data);
        await page.locator('button[title="add an item"]').click();
        await setProperty(page, 2, "jobopts", "JSON", `{"jobId":"${jobId}"}`);
      });
      await dropFromPalette(page, "inject", 300, 200);
      await editSelected(page, "get job", async () => {
        await setProperty(page, 1, "cmd", "string", "getJob");
        await setProperty(page, 0, "jobId", "string", jobId);
      });
      await dropFromPalette(page, "bullmq cmd", 550, 130);
      await editSelected(page, "queue cmd");
      const named = (name) =>
        page.locator("g.red-ui-flow-node", { hasText: name });
      const cmd = named("queue cmd");
      await configure(page, adapter, cmd, queue, {}, true);
      await dropFromPalette(page, "debug", 800, 130);
      await editSelected(page, "reply");
      await wire(page, named("add job"), cmd);
      await wire(page, named("get job"), cmd);
      await wire(page, cmd, named("reply"));
      await snap("wired-flow");
      await deploy(page);
      await openDebugSidebar(page);
      await expect(cmd.locator(".red-ui-flow-node-status-label")).toHaveText(
        "connected",
      );
      await snap("status");
      await clickInject(named("add job"));
      await expect(debugEntry(page, "reply", jobId)).toHaveCount(1);
      await clickInject(named("get job"));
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
      await node(page, "run").dblclick();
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
