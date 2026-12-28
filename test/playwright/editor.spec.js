const fs = require("node:fs");
const path = require("node:path");
const { expect, test } = require("@playwright/test");

// Raw V8 coverage of the editor scripts, one file per test, read by
// scripts/check-editor-coverage.js. Node-RED injects the node scripts
// dynamically, so they have no URL: reportAnonymousScripts is required.
// Playwright empties test-results on start, so this lives under coverage/.
const COVERAGE_DIR = path.join(__dirname, "../../coverage/editor-raw");

// Coverage is a report, never a gate: a failure in these hooks logs and the test continues.
let coverageStarted = false;

test.beforeEach(async ({ page }) => {
  coverageStarted = false;
  try {
    await page.coverage.startJSCoverage({
      reportAnonymousScripts: true,
      resetOnNavigation: false,
    });
    coverageStarted = true;
  } catch (err) {
    console.warn(`editor coverage not started: ${err.message}`);
  }
});

test.afterEach(async ({ page }, testInfo) => {
  if (!coverageStarted) {
    return;
  }
  try {
    const entries = await page.coverage.stopJSCoverage();
    fs.mkdirSync(COVERAGE_DIR, { recursive: true });
    fs.writeFileSync(
      path.join(COVERAGE_DIR, `${testInfo.testId}.json`),
      JSON.stringify(
        entries.filter((entry) => entry.source?.includes("bullmq")),
      ),
    );
  } catch (err) {
    console.warn(`editor coverage not written: ${err.message}`);
  }
});

test("@smoke loads BullMQ node definitions in the Node-RED editor", async ({
  page,
}) => {
  await page.goto("/");
  await page.waitForFunction(
    () =>
      window.RED &&
      RED.nodes &&
      RED.nodes.getType &&
      RED.nodes.getType("bullmq flow"),
  );

  const definitions = await page.evaluate(() => ({
    config: RED.nodes.getType("bullmq-queue-server"),
    cmd: RED.nodes.getType("bullmq cmd"),
    run: RED.nodes.getType("bullmq run"),
    job: RED.nodes.getType("bullmq job"),
    events: RED.nodes.getType("bullmq events"),
    flow: RED.nodes.getType("bullmq flow"),
  }));

  expect(definitions.config.defaults.deployment.value).toBe("single");
  expect(definitions.config.defaults.clusterNodes.value).toBe("");
  expect(definitions.config.defaults.sentinels.value).toBe("");
  expect(definitions.run.defaults.completionMode.value).toBe("immediate");
  expect(definitions.run.defaults.ackTimeout.value).toBe(300000);
  expect(definitions.run.defaults.maxStartedAttempts.value).toBe(100);
  expect(definitions.job.defaults.action.value).toBe("complete");
  expect(definitions.events.defaults.events.value).toBe("");
  expect(definitions.flow.defaults.queue.type).toBe("bullmq-queue-server");
  expect(definitions.cmd.defaults.queue.type).toBe("bullmq-queue-server");
});

test("loads BullMQ config and worker editor templates", async ({ page }) => {
  await page.goto("/");
  const configTemplate = await page
    .locator('script[data-template-name="bullmq-queue-server"]')
    .textContent();
  const runTemplate = await page
    .locator('script[data-template-name="bullmq run"]')
    .textContent();

  for (const id of [
    "node-config-input-deployment",
    "node-config-input-clusterNodes",
    "node-config-input-sentinels",
    "node-config-input-sentinelMasterName",
    "node-config-input-tlsRejectUnauthorized",
    "node-config-input-prefix",
  ]) {
    expect(configTemplate).toContain(id);
  }

  for (const id of [
    "node-input-completionMode",
    "node-input-ackTimeout",
    "node-input-concurrency",
    "node-input-maxStartedAttempts",
    "node-input-limiterMax",
    "node-input-limiterDuration",
  ]) {
    expect(runTemplate).toContain(id);
  }
});

test("@smoke toggles deployment and completion-specific rows", async ({
  page,
}) => {
  await page.goto("/");
  await page.waitForFunction(() => {
    const loader = document.querySelector("#red-ui-loading-progress");
    return (
      window.RED &&
      RED.nodes.getType("bullmq run") &&
      RED.workspaces.active() &&
      loader &&
      getComputedStyle(loader).display === "none"
    );
  });

  await page.evaluate(() => {
    const definition = RED.nodes.getType("bullmq run");
    const node = {
      id: RED.nodes.id(),
      type: "bullmq run",
      z: RED.workspaces.active(),
      _def: definition,
      name: "",
      queue: "",
      completionMode: "immediate",
      ackTimeout: 300000,
      concurrency: 1,
      maxStartedAttempts: 100,
      limiterMax: "",
      limiterDuration: "",
      inputs: definition.inputs,
      outputs: definition.outputs,
      x: 100,
      y: 100,
      wires: [[]],
    };
    RED.nodes.add(node);
    RED.editor.edit(node);
  });
  await expect(page.locator("#node-input-completionMode")).toBeVisible();
  await expect(page.locator("#node-input-maxStartedAttempts")).toHaveValue(
    "100",
  );
  await expect(page.locator(".bull-ack-timeout-row")).toBeHidden();
  await page.locator("#node-input-completionMode").selectOption("manual");
  await expect(page.locator(".bull-ack-timeout-row")).toBeVisible();
  await page.locator("#node-dialog-cancel").click();

  await page.evaluate(() => {
    RED.editor.editConfig("", "bullmq-queue-server", "_ADD_");
  });
  await expect(page.locator("#node-config-input-deployment")).toBeVisible();
  await page.locator("#node-config-input-deployment").selectOption("cluster");
  await openTab(page, CONFIG_TABS, "Advanced");
  await expect(page.locator(".bull-db-row")).toBeHidden();
  await openTab(page, CONFIG_TABS, "Connection");
  await page.locator("#node-config-input-deployment").selectOption("sentinel");
  await openTab(page, CONFIG_TABS, "Advanced");
  await expect(page.locator(".bull-db-row")).toBeVisible();
  await page.locator("#node-config-dialog-cancel").click();
});

test("telemetry fields toggle their rows and persist across dialog close and reopen", async ({
  page,
}) => {
  await page.goto("/");
  await page.waitForFunction(() => {
    const loader = document.querySelector("#red-ui-loading-progress");
    return (
      window.RED &&
      RED.nodes.getType("bullmq-queue-server") &&
      RED.workspaces.active() &&
      loader &&
      getComputedStyle(loader).display === "none"
    );
  });

  await page.evaluate(() => {
    RED.editor.editConfig("", "bullmq-queue-server", "_ADD_");
  });

  await page.locator("#node-config-input-name").fill("telemetry-queue");
  await openTab(page, CONFIG_TABS, "Advanced");
  await expect(page.locator("#node-config-input-telemetry")).toBeVisible();
  await expect(
    page.locator("#node-config-input-telemetryServiceName"),
  ).toBeHidden();
  await expect(
    page.locator("#node-config-input-telemetryMetrics"),
  ).toBeHidden();

  await page.locator("#node-config-input-telemetry").check();
  await expect(
    page.locator("#node-config-input-telemetryServiceName"),
  ).toBeVisible();
  await expect(
    page.locator("#node-config-input-telemetryMetrics"),
  ).toBeVisible();

  await page
    .locator("#node-config-input-telemetryServiceName")
    .fill("my-otel-service");
  await page.locator("#node-config-input-telemetryMetrics").check();

  await page.locator("#node-config-dialog-ok").click();
  await expect(page.locator("#node-config-dialog-ok")).toHaveCount(0);

  const configId = await page.evaluate(() => {
    let id;
    RED.nodes.eachConfig((node) => {
      if (
        node.type === "bullmq-queue-server" &&
        node.name === "telemetry-queue"
      ) {
        id = node.id;
      }
    });
    return id;
  });
  expect(configId).toBeTruthy();

  await page.evaluate((id) => {
    RED.editor.editConfig("", "bullmq-queue-server", id);
  }, configId);

  await openTab(page, CONFIG_TABS, "Advanced");
  await expect(page.locator("#node-config-input-telemetry")).toBeChecked();
  await expect(
    page.locator("#node-config-input-telemetryServiceName"),
  ).toBeVisible();
  await expect(
    page.locator("#node-config-input-telemetryServiceName"),
  ).toHaveValue("my-otel-service");
  await expect(
    page.locator("#node-config-input-telemetryMetrics"),
  ).toBeChecked();

  await page.locator("#node-config-dialog-cancel").click();
});

test("auto-removal fields are prefilled with bounded defaults and persist", async ({
  page,
}) => {
  await page.goto("/");
  await page.waitForFunction(() => {
    const loader = document.querySelector("#red-ui-loading-progress");
    return (
      window.RED &&
      RED.nodes.getType("bullmq-queue-server") &&
      RED.workspaces.active() &&
      loader &&
      getComputedStyle(loader).display === "none"
    );
  });

  await page.evaluate(() => {
    RED.editor.editConfig("", "bullmq-queue-server", "_ADD_");
  });

  // A new queue must arrive bounded: blank fields keep every job forever.
  await page.locator("#node-config-input-name").fill("retention-queue");
  await openTab(page, CONFIG_TABS, "Advanced");
  await expect(page.locator("#node-config-input-removeOnComplete")).toHaveValue(
    "1000",
  );
  await expect(page.locator("#node-config-input-removeOnFail")).toHaveValue(
    "5000",
  );

  // Rejecting -1 or 1.5 is not typed here: Node-RED adds its input-error class only once the
  // dialog's own change/keyup handlers are attached, so racing them was flaky. The imported
  // nodes' validity is asserted in "the editor accepts blank or whole-number keep counts ...",
  // and the runtime rejects the same values (test/integration-standalone.test.js, "an invalid
  // config node logs its diagnostic ...").

  await page.locator("#node-config-input-removeOnComplete").fill("25");
  await page.locator("#node-config-input-removeOnFail").fill("");
  await page.locator("#node-config-dialog-ok").click();
  await expect(page.locator("#node-config-dialog-ok")).toHaveCount(0);

  const stored = await page.evaluate(() => {
    let found = null;
    RED.nodes.eachConfig((config) => {
      if (
        config.type === "bullmq-queue-server" &&
        config.name === "retention-queue"
      ) {
        found = {
          complete: config.removeOnComplete,
          fail: config.removeOnFail,
        };
      }
    });
    return found;
  });
  expect(stored).toEqual({ complete: "25", fail: "" });
});

async function openEditor(page) {
  await page.goto("/");
  await page.waitForFunction(() => {
    const loader = document.querySelector("#red-ui-loading-progress");
    return (
      window.RED &&
      RED.nodes.getType("bullmq-queue-server") &&
      RED.workspaces.active() &&
      loader &&
      getComputedStyle(loader).display === "none"
    );
  });
}

// Tabs of the two tabbed dialogs, as in the Node-RED MQTT broker dialog.
const CONFIG_TABS = "bullmq-config-tabs";
const RUN_TABS = "bullmq-run-tabs";
const openTab = (page, tabsId, label) =>
  page.locator(`#${tabsId} a`).filter({ hasText: label }).click();
// The dialog is open once oneditprepare has made its tabs: the rows exist from
// the template on, but stay hidden until a tab shows them.
async function openConfig(page, id = "_ADD_") {
  await page.evaluate((id) => {
    RED.editor.editConfig("", "bullmq-queue-server", id);
  }, id);
  await expect(page.locator(`#${CONFIG_TABS} a`)).toHaveCount(3);
}
const configIds = (names) => names.map((n) => `#node-config-input-${n}`);

// A valid queue config node, so that a worker's only invalid setting is the one
// a test sets. Returns its id.
async function importQueue(page) {
  return page.evaluate(() => {
    const id = RED.nodes.id();
    RED.view.importNodes([
      {
        id,
        type: "bullmq-queue-server",
        name: `queue-${id}`,
        backend: "redis",
        deployment: "single",
        address: "127.0.0.1",
        port: "6379",
        removeOnComplete: "1000",
        removeOnFail: "5000",
      },
    ]);
    return id;
  });
}

async function openNodeDialog(page, type, props = {}) {
  await page.evaluate(
    ([type, props]) => {
      const def = RED.nodes.getType(type);
      const node = {
        id: RED.nodes.id(),
        type,
        z: RED.workspaces.active(),
        _def: def,
        x: 100,
        y: 100,
        inputs: def.inputs,
        outputs: def.outputs,
        wires: [],
      };
      for (const [key, entry] of Object.entries(def.defaults)) {
        node[key] = entry.value;
      }
      Object.assign(node, props);
      RED.nodes.add(node);
      RED.editor.edit(node);
    },
    [type, props],
  );
  await expect(page.locator("#node-dialog-ok")).toBeVisible();
  // The tray finishes opening on its own timers and raises its layer to 13 at the end. A Cancel
  // before that can leave the dialog open.
  await expect(page.locator("#red-ui-editor-stack")).toHaveCSS("z-index", "13");
  if (type === "bullmq run") {
    await expect(page.locator(`#${RUN_TABS} a`)).toHaveCount(2);
  }
}

// Every field of the config dialog, and the tab that holds it.
const CONFIG_FIELDS = {
  connection: [
    "name",
    "backend",
    "deployment",
    "address",
    "port",
    "clusterNodes",
    "sentinels",
    "sentinelMasterName",
    "database",
  ],
  security: [
    "username",
    "password",
    "sentinelUsername",
    "sentinelPassword",
    "tls",
    "sentinelTls",
    "tlsRejectUnauthorized",
    "tlsServerName",
    "tlsCa",
    "tlsCert",
    "tlsKey",
  ],
  advanced: [
    "db",
    "prefix",
    "schema",
    "max",
    "migrate",
    "removeOnComplete",
    "removeOnFail",
    "telemetry",
    "telemetryServiceName",
    "telemetryMetrics",
  ],
};
const RUN_FIELDS = {
  general: ["name", "queue", "completionMode", "ackTimeout", "concurrency"],
  advanced: ["maxStartedAttempts", "limiterMax", "limiterDuration"],
};

// Clicks each tab, and expects the listed fields visible and every other
// field of every tab hidden.
async function expectTabs(page, tabsId, prefix, fields, visible) {
  const all = Object.values(fields).flat();
  for (const [tab, ids] of Object.entries(visible)) {
    await openTab(page, tabsId, tab[0].toUpperCase() + tab.slice(1));
    for (const id of all) {
      const field = page.locator(`#${prefix}-${id}`);
      if (ids.includes(id)) {
        await expect(field, `${id} on ${tab}`).toBeVisible();
      } else {
        await expect(field, `${id} not on ${tab}`).toBeHidden();
      }
    }
  }
}

test("@smoke PostgreSQL backend toggles its rows, keeps per-backend ports, and persists", async ({
  page,
}) => {
  await openEditor(page);
  await page.evaluate(() => {
    RED.editor.editConfig("", "bullmq-queue-server", "_ADD_");
  });

  // Redis is the default backend, so its topology rows own the dialog.
  await expect(page.locator("#node-config-input-backend")).toHaveValue("redis");
  await expect(page.locator("#node-config-input-deployment")).toBeVisible();
  await expect(page.locator("#node-config-input-database")).toBeHidden();
  await expect(page.locator("#node-config-input-port")).toHaveValue("6379");
  await openTab(page, CONFIG_TABS, "Advanced");
  await expect(page.locator("#node-config-input-prefix")).toBeVisible();
  await openTab(page, CONFIG_TABS, "Connection");

  await page.locator("#node-config-input-backend").selectOption("postgres");

  // Redis-shaped rows give way to the database rows; host and port are shared
  // and must stay, since PostgreSQL needs them too.
  await expect(page.locator("#node-config-input-deployment")).toBeHidden();
  await expect(page.locator("#node-config-input-address")).toBeVisible();
  await expect(page.locator("#node-config-input-port")).toBeVisible();
  await expect(page.locator("#node-config-input-database")).toBeVisible();
  await openTab(page, CONFIG_TABS, "Advanced");
  await expect(page.locator("#node-config-input-prefix")).toBeHidden();
  await expect(page.locator("#node-config-input-db")).toBeHidden();
  await expect(page.locator("#node-config-input-schema")).toBeVisible();
  await expect(page.locator("#node-config-input-max")).toBeVisible();
  await expect(page.locator("#node-config-input-migrate")).toBeVisible();
  await openTab(page, CONFIG_TABS, "Connection");

  // The shared port field follows the backend, and migrations match the
  // runtime default rather than an unchecked box.
  await expect(page.locator("#node-config-input-port")).toHaveValue("5432");
  await expect(page.locator("#node-config-input-migrate")).toBeChecked();

  // Each backend keeps its own value while the dialog is open. Using 5432 as
  // a deliberate Redis port pins the collision with PostgreSQL's default.
  await page.locator("#node-config-input-backend").selectOption("redis");
  await page.locator("#node-config-input-port").fill("5432");
  await page.locator("#node-config-input-backend").selectOption("postgres");
  await page.locator("#node-config-input-port").fill("15432");
  await page.locator("#node-config-input-backend").selectOption("redis");
  await expect(page.locator("#node-config-input-port")).toHaveValue("5432");
  await page.locator("#node-config-input-backend").selectOption("postgres");
  await expect(page.locator("#node-config-input-port")).toHaveValue("15432");

  await page.locator("#node-config-input-name").fill("postgres-queue");
  await page.locator("#node-config-input-port").fill("5432");
  await page.locator("#node-config-input-database").fill("bullmq");
  await openTab(page, CONFIG_TABS, "Advanced");
  await page.locator("#node-config-input-schema").fill("jobs");
  await page.locator("#node-config-input-max").fill("4");
  await page.locator("#node-config-input-migrate").uncheck();
  await openTab(page, CONFIG_TABS, "Security");
  await page.locator("#node-config-input-password").fill("pg-password-secret");
  await page.locator("#node-config-input-tls").check();
  await page
    .locator("#node-config-input-tlsCert")
    .fill("pg-client-cert-secret");

  await page.locator("#node-config-dialog-ok").click();
  await expect(page.locator("#node-config-dialog-ok")).toHaveCount(0);

  const configId = await page.evaluate(() => {
    let id;
    RED.nodes.eachConfig((node) => {
      if (
        node.type === "bullmq-queue-server" &&
        node.name === "postgres-queue"
      ) {
        id = node.id;
      }
    });
    return id;
  });
  expect(configId).toBeTruthy();

  const exportedFlows = JSON.stringify(
    await (await page.request.get("/flows")).json(),
  );
  expect(exportedFlows).not.toContain("pg-password-secret");
  expect(exportedFlows).not.toContain("pg-client-cert-secret");

  await page.evaluate((id) => {
    RED.editor.editConfig("", "bullmq-queue-server", id);
  }, configId);

  await expect(page.locator("#node-config-input-backend")).toHaveValue(
    "postgres",
  );
  await expect(page.locator("#node-config-input-database")).toHaveValue(
    "bullmq",
  );
  await openTab(page, CONFIG_TABS, "Advanced");
  await expect(page.locator("#node-config-input-schema")).toHaveValue("jobs");
  await expect(page.locator("#node-config-input-max")).toHaveValue("4");
  await expect(page.locator("#node-config-input-migrate")).not.toBeChecked();
  await openTab(page, CONFIG_TABS, "Security");
  await expect(page.locator("#node-config-input-tls")).toBeChecked();
  await expect(page.locator("#node-config-input-tlsCert")).toBeVisible();
  await openTab(page, CONFIG_TABS, "Connection");
  await expect(page.locator("#node-config-input-deployment")).toBeHidden();

  await page.locator("#node-config-dialog-cancel").click();
});

test("Redis ignores an invalid hidden PostgreSQL pool size", async ({
  page,
}) => {
  await openEditor(page);
  await page.evaluate(() => {
    RED.editor.editConfig("", "bullmq-queue-server", "_ADD_");
  });

  await page.locator("#node-config-input-name").fill("redis-hidden-pg");
  await page.locator("#node-config-input-backend").selectOption("postgres");
  await openTab(page, CONFIG_TABS, "Advanced");
  await page.locator("#node-config-input-max").fill("0");
  await openTab(page, CONFIG_TABS, "Connection");
  await page.locator("#node-config-input-backend").selectOption("redis");
  await page.locator("#node-config-dialog-ok").click();
  await expect(page.locator("#node-config-dialog-ok")).toHaveCount(0);

  // The dialog closing proves nothing on its own: Node-RED marks a node
  // invalid rather than blocking OK. Read the node's own validity, which is
  // what paints the error triangle on every node using this config -- and the
  // Pool Max row is hidden on Redis, so there would be no field to correct.
  const state = await page.evaluate(() => {
    let found;
    RED.nodes.eachConfig((node) => {
      if (
        node.type === "bullmq-queue-server" &&
        node.name === "redis-hidden-pg"
      ) {
        found = node;
      }
    });
    return { backend: found.backend, max: found.max, valid: found.valid };
  });
  expect(state.backend).toBe("redis");
  expect(state.max).toBe("0");
  expect(state.valid).not.toBe(false);
});

test("a config saved without a backend property reopens as Redis with migrations and TLS verification on", async ({
  page,
}) => {
  await openEditor(page);

  // Build the node through Node-RED's own dialog, then strip the two
  // properties the backend selector introduced. That is exactly what a flow
  // saved before it existed looks like on disk, and editor defaults never
  // migrate saved JSON.
  await page.evaluate(() => {
    RED.editor.editConfig("", "bullmq-queue-server", "_ADD_");
  });
  await expect(page.locator("#node-config-input-name")).toBeVisible();
  await page.locator("#node-config-input-name").fill("legacy-queue");
  await page.locator("#node-config-dialog-ok").click();
  await expect(page.locator("#node-config-dialog-ok")).toHaveCount(0);

  const configId = await page.evaluate(() => {
    let id;
    RED.nodes.eachConfig((node) => {
      if (node.type === "bullmq-queue-server" && node.name === "legacy-queue") {
        id = node.id;
      }
    });
    const node = RED.nodes.node(id);
    delete node.backend;
    delete node.migrate;
    delete node.tlsRejectUnauthorized;
    return id;
  });
  expect(configId).toBeTruthy();

  // Opening a legacy node must present the runtime's own defaults, not blanks.
  await page.evaluate((id) => {
    RED.editor.editConfig("", "bullmq-queue-server", id);
  }, configId);
  await expect(page.locator("#node-config-input-name")).toBeVisible();

  await expect(
    page.locator("#node-config-input-backend"),
    "a flow with no backend property must read as Redis",
  ).toHaveValue("redis");
  await expect(page.locator("#node-config-input-deployment")).toBeVisible();
  await expect(page.locator("#node-config-input-database")).toBeHidden();
  // The runtime treats a missing migrate as enabled; the box must agree, or
  // simply reopening and saving a legacy flow would silently turn it off.
  await expect(page.locator("#node-config-input-migrate")).toBeChecked();
  // The same for TLS verification: the runtime verifies when the property is
  // missing, so the box must not save it off.
  await expect(
    page.locator("#node-config-input-tlsRejectUnauthorized"),
  ).toBeChecked();

  // Saving is where a wrong default would become permanent, so persist it and
  // read the node back.
  await page.locator("#node-config-dialog-ok").click();
  await expect(page.locator("#node-config-dialog-ok")).toHaveCount(0);

  const saved = await page.evaluate((id) => {
    const node = RED.nodes.node(id);
    return {
      backend: node.backend,
      migrate: node.migrate,
      tlsRejectUnauthorized: node.tlsRejectUnauthorized,
    };
  }, configId);
  expect(saved.backend).toBe("redis");
  expect(saved.migrate).toBe(true);
  expect(saved.tlsRejectUnauthorized).toBe(true);
});

test("Verify TLS is on for a new config and can be turned off, and the choice persists", async ({
  page,
}) => {
  await openEditor(page);
  await page.evaluate(() => {
    RED.editor.editConfig("", "bullmq-queue-server", "_ADD_");
  });
  await expect(page.locator("#node-config-input-name")).toBeVisible();
  await page.locator("#node-config-input-name").fill("unverified-queue");
  await openTab(page, CONFIG_TABS, "Security");
  await page.locator("#node-config-input-tls").check();
  const verify = page.locator("#node-config-input-tlsRejectUnauthorized");
  await expect(verify).toBeChecked();
  await verify.uncheck();
  await page.locator("#node-config-dialog-ok").click();
  await expect(page.locator("#node-config-dialog-ok")).toHaveCount(0);

  const id = await page.evaluate(() => {
    let found;
    RED.nodes.eachConfig((node) => {
      if (node.name === "unverified-queue") {
        found = node.id;
      }
    });
    return found;
  });
  expect(
    await page.evaluate((id) => RED.nodes.node(id).tlsRejectUnauthorized, id),
  ).toBe(false);
  // Reopening shows the saved choice, not the default.
  await page.evaluate((id) => {
    RED.editor.editConfig("", "bullmq-queue-server", id);
  }, id);
  await expect(page.locator("#node-config-input-name")).toBeVisible();
  await expect(verify).not.toBeChecked();
});

// An imported flow can hold null or "" for TLS verification, which the runtime
// treats as on, or a ${NAME} reference that Node-RED resolves at runtime.
// Editing anything else in the dialog and deploying must keep verification on,
// or keep the reference, in the deployed flow.
for (const [saved, expected] of [
  [undefined, true],
  [null, true],
  ["", true],
  ["   ", true],
  ["true ", true],
  ["${VERIFY_TLS}", "${VERIFY_TLS}"],
  ["$(VERIFY_TLS)", "$(VERIFY_TLS)"],
  ["$(VERIFY_TLS(prod))", "$(VERIFY_TLS(prod))"],
]) {
  test(`an imported config with tlsRejectUnauthorized ${JSON.stringify(saved)} deploys as ${JSON.stringify(expected)}`, async ({
    page,
  }) => {
    await openEditor(page);
    // Unique per run: the deployed flows stay on the shared server.
    const id = `tlsimport${Date.now().toString(16)}${Math.random().toString(16).slice(2, 6)}`;
    await page.locator("#red-ui-workspace-chart").click();
    await page.keyboard.press("Control+i");
    await page.locator("#red-ui-clipboard-dialog-import-text").fill(
      JSON.stringify([
        {
          id,
          type: "bullmq-queue-server",
          name: `${id}-before`,
          backend: "redis",
          deployment: "single",
          address: "127.0.0.1",
          port: "6379",
          tls: true,
          tlsRejectUnauthorized: saved,
        },
      ]),
    );
    await page.locator("#red-ui-clipboard-dialog-ok").click();
    await expect(page.locator("#red-ui-clipboard-dialog-ok")).toBeHidden();

    await page.evaluate((id) => {
      RED.editor.editConfig("", "bullmq-queue-server", id);
    }, id);
    const box = page.locator("#node-config-input-tlsRejectUnauthorized");
    if (expected === true) {
      await expect(box).toBeChecked();
    } else {
      expect(await box.evaluate((el) => el.indeterminate)).toBe(true);
    }
    // TLS is on, so its rows (Verify TLS among them) are reachable.
    await openTab(page, CONFIG_TABS, "Security");
    await expect(box).toBeVisible();
    await openTab(page, CONFIG_TABS, "Connection");
    await page.locator("#node-config-input-name").fill(`${id}-after`);
    await page.locator("#node-config-dialog-ok").click();
    await expect(page.locator("#node-config-dialog-ok")).toHaveCount(0);

    const deployed = page.locator(".red-ui-notification", {
      hasText: "Successfully deployed",
    });
    await page.locator("#red-ui-header-button-deploy").click();
    await expect(deployed).toBeVisible();
    const node = (await (await page.request.get("/flows")).json()).find(
      (n) => n.id === id,
    );
    expect(node.name).toBe(`${id}-after`);
    expect(node.tlsRejectUnauthorized).toBe(expected);
  });
}

// TLS itself set by an environment variable: the certificate rows stay
// reachable, and an edit to one of them keeps the reference.
test("a config with TLS set by ${USE_TLS} shows its TLS rows and keeps the reference", async ({
  page,
}) => {
  await openEditor(page);
  const id = `tlsenv${Date.now().toString(16)}`;
  await page.evaluate((id) => {
    RED.view.importNodes([
      {
        id,
        type: "bullmq-queue-server",
        name: id,
        backend: "redis",
        deployment: "single",
        address: "127.0.0.1",
        port: "6379",
        tls: "${USE_TLS}",
      },
    ]);
    RED.editor.editConfig("", "bullmq-queue-server", id);
  }, id);
  await openTab(page, CONFIG_TABS, "Security");
  await expect(page.locator("#node-config-input-tlsServerName")).toBeVisible();
  await page.locator("#node-config-input-tlsServerName").fill("redis.example");
  await page.locator("#node-config-dialog-ok").click();
  await expect(page.locator("#node-config-dialog-ok")).toHaveCount(0);
  const node = await page.evaluate((id) => {
    const n = RED.nodes.node(id);
    return { tls: n.tls, tlsServerName: n.tlsServerName };
  }, id);
  expect(node).toEqual({ tls: "${USE_TLS}", tlsServerName: "redis.example" });
});

// Fields that show in every state of the config dialog.
const BASE = {
  connection: ["name", "backend"],
  security: ["username", "password", "tls"],
  advanced: ["removeOnComplete", "removeOnFail", "telemetry"],
};
const withFields = (extra) => ({
  connection: [...BASE.connection, ...(extra.connection ?? [])],
  security: [...BASE.security, ...(extra.security ?? [])],
  advanced: [...BASE.advanced, ...(extra.advanced ?? [])],
});
const TLS_FIELDS = [
  "tlsRejectUnauthorized",
  "tlsServerName",
  "tlsCa",
  "tlsCert",
  "tlsKey",
];

test("@smoke each config setting sits on its tab and a tab click shows its rows only", async ({
  page,
}) => {
  await openEditor(page);
  await openConfig(page);
  await expect(page.locator("#node-config-input-name")).toBeVisible();

  // Redis standalone: the first tab is the open one.
  await expectTabs(
    page,
    CONFIG_TABS,
    "node-config-input",
    CONFIG_FIELDS,
    withFields({
      connection: ["deployment", "address", "port"],
      advanced: ["db", "prefix"],
    }),
  );

  await openTab(page, CONFIG_TABS, "Connection");
  await page.locator("#node-config-input-deployment").selectOption("cluster");
  await expectTabs(
    page,
    CONFIG_TABS,
    "node-config-input",
    CONFIG_FIELDS,
    withFields({
      connection: ["deployment", "clusterNodes"],
      advanced: ["prefix"],
    }),
  );

  await openTab(page, CONFIG_TABS, "Connection");
  await page.locator("#node-config-input-deployment").selectOption("sentinel");
  await openTab(page, CONFIG_TABS, "Security");
  await page.locator("#node-config-input-tls").check();
  await page.locator("#node-config-input-sentinelTls").check();
  await page.locator("#node-config-input-tls").uncheck();
  await expectTabs(
    page,
    CONFIG_TABS,
    "node-config-input",
    CONFIG_FIELDS,
    withFields({
      connection: ["deployment", "sentinels", "sentinelMasterName"],
      security: ["sentinelUsername", "sentinelPassword", "sentinelTls"],
      advanced: ["db", "prefix"],
    }),
  );

  // PostgreSQL with TLS and telemetry on.
  await openTab(page, CONFIG_TABS, "Connection");
  await page.locator("#node-config-input-backend").selectOption("postgres");
  await openTab(page, CONFIG_TABS, "Security");
  await page.locator("#node-config-input-tls").check();
  await openTab(page, CONFIG_TABS, "Advanced");
  await page.locator("#node-config-input-telemetry").check();
  await expectTabs(
    page,
    CONFIG_TABS,
    "node-config-input",
    CONFIG_FIELDS,
    withFields({
      connection: ["address", "port", "database"],
      security: TLS_FIELDS,
      advanced: [
        "schema",
        "max",
        "migrate",
        "telemetryServiceName",
        "telemetryMetrics",
      ],
    }),
  );
});

test("@smoke each run setting sits on its tab and a tab click shows its rows only", async ({
  page,
}) => {
  await openEditor(page);
  await openNodeDialog(page, "bullmq run");
  await expectTabs(page, RUN_TABS, "node-input", RUN_FIELDS, {
    general: ["name", "queue", "completionMode", "concurrency"],
    advanced: ["maxStartedAttempts", "limiterMax", "limiterDuration"],
  });
  await openTab(page, RUN_TABS, "General");
  await page.locator("#node-input-completionMode").selectOption("manual");
  await expectTabs(page, RUN_TABS, "node-input", RUN_FIELDS, {
    general: ["name", "queue", "completionMode", "ackTimeout", "concurrency"],
    advanced: ["maxStartedAttempts", "limiterMax", "limiterDuration"],
  });
  await page.locator("#node-dialog-cancel").click();
});

test("the single-page nodes have no tabs", async ({ page }) => {
  await openEditor(page);
  for (const type of [
    "bullmq cmd",
    "bullmq job",
    "bullmq events",
    "bullmq flow",
  ]) {
    await openNodeDialog(page, type);
    // Node-RED's own Properties, Description and Appearance tabs stay.
    await expect(page.locator('.red-ui-tray [id^="bullmq-"]')).toHaveCount(0);
    await page.locator("#node-dialog-cancel").click();
    await expect(page.locator("#node-dialog-cancel")).toHaveCount(0);
  }
});

// The layout of every dialog and every tab. A label must stay on one line, a
// control must sit beside its label, and nothing may run past its row.
async function layoutProblems(page) {
  return page.evaluate(() => {
    const visible = (el) => el.getClientRects().length > 0;
    const problems = [];
    const rows = [...document.querySelectorAll(".red-ui-tray .form-row")];
    for (const row of rows.filter(visible)) {
      const label = row.querySelector(":scope > label");
      if (!label || !visible(label)) continue;
      const name = label.textContent.trim();
      const style = getComputedStyle(label);
      const line =
        parseFloat(style.lineHeight) || parseFloat(style.fontSize) * 1.2;
      const box = label.getBoundingClientRect();
      if (box.height > 1.5 * line) {
        problems.push(`label "${name}" wraps (${box.height} > 1.5 x ${line})`);
      }
      const rowBox = row.getBoundingClientRect();
      const controls = [
        ...row.querySelectorAll(
          ":scope > input, :scope > select, :scope > textarea, :scope > span, :scope > div",
        ),
      ].filter(visible);
      for (const control of controls) {
        const at = control.getBoundingClientRect();
        const what = `${control.tagName.toLowerCase()} of "${name}"`;
        if (at.top >= box.bottom) {
          problems.push(`${what} sits below its label`);
        }
        if (at.right > rowBox.right + 0.5) {
          problems.push(
            `${what} runs past the row (${at.right} > ${rowBox.right})`,
          );
        }
      }
    }
    return problems;
  });
}

for (const [width, height] of [
  [1280, 800],
  [2560, 1440],
]) {
  test(`@smoke no label wraps and no control leaves its row at ${width}x${height}`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height });
    await openEditor(page);
    const check = async (where) =>
      expect(await layoutProblems(page), where).toEqual([]);

    // The config dialog on each backend, with TLS and telemetry on, and Sentinel.
    await openConfig(page);
    await expect(page.locator("#node-config-input-name")).toBeVisible();
    await openTab(page, CONFIG_TABS, "Security");
    await page.locator("#node-config-input-tls").check();
    await openTab(page, CONFIG_TABS, "Advanced");
    await page.locator("#node-config-input-telemetry").check();
    for (const [backend, deployment] of [
      ["redis", "single"],
      ["redis", "sentinel"],
      ["redis", "cluster"],
      ["postgres", "single"],
    ]) {
      await openTab(page, CONFIG_TABS, "Connection");
      await page.locator("#node-config-input-backend").selectOption(backend);
      if (backend === "redis") {
        await page
          .locator("#node-config-input-deployment")
          .selectOption(deployment);
      }
      if (deployment === "sentinel") {
        await openTab(page, CONFIG_TABS, "Security");
        await page.locator("#node-config-input-sentinelTls").check();
      }
      for (const tab of ["Connection", "Security", "Advanced"]) {
        await openTab(page, CONFIG_TABS, tab);
        await check(`config ${backend} ${deployment} ${tab}`);
      }
    }
    await page.locator("#node-config-dialog-cancel").click();
    await expect(page.locator("#node-config-dialog-cancel")).toHaveCount(0);

    // The worker dialog, immediate and manual.
    await openNodeDialog(page, "bullmq run", { completionMode: "manual" });
    for (const tab of ["General", "Advanced"]) {
      await openTab(page, RUN_TABS, tab);
      await check(`run ${tab}`);
    }
    await page.locator("#node-dialog-cancel").click();
    await expect(page.locator("#node-dialog-cancel")).toHaveCount(0);

    // The single-page dialogs.
    for (const type of [
      "bullmq cmd",
      "bullmq job",
      "bullmq events",
      "bullmq flow",
    ]) {
      await openNodeDialog(page, type);
      await check(type);
      await page.locator("#node-dialog-cancel").click();
      await expect(page.locator("#node-dialog-cancel")).toHaveCount(0);
    }
  });
}

test("worker settings on both tabs persist across Done and reopen", async ({
  page,
}) => {
  await openEditor(page);
  await openNodeDialog(page, "bullmq run");
  await page.locator("#node-input-completionMode").selectOption("manual");
  await page.locator("#node-input-ackTimeout").fill("45000");
  await page.locator("#node-input-concurrency").fill("3");
  await openTab(page, RUN_TABS, "Advanced");
  await page.locator("#node-input-maxStartedAttempts").fill("7");
  await page.locator("#node-input-limiterMax").fill("10");
  await page.locator("#node-input-limiterDuration").fill("2000");
  await page.locator("#node-dialog-ok").click();
  await expect(page.locator("#node-dialog-ok")).toHaveCount(0);

  const id = await page.evaluate(() => {
    let found;
    RED.nodes.eachNode((n) => {
      if (n.type === "bullmq run" && n.limiterMax === "10") found = n.id;
    });
    return found;
  });
  expect(id).toBeTruthy();
  await page.evaluate((id) => RED.editor.edit(RED.nodes.node(id)), id);
  await expect(page.locator(`#${RUN_TABS} a`)).toHaveCount(2);
  await expect(page.locator("#node-input-ackTimeout")).toHaveValue("45000");
  await expect(page.locator("#node-input-concurrency")).toHaveValue("3");
  await openTab(page, RUN_TABS, "Advanced");
  await expect(page.locator("#node-input-maxStartedAttempts")).toHaveValue("7");
  await expect(page.locator("#node-input-limiterMax")).toHaveValue("10");
  await expect(page.locator("#node-input-limiterDuration")).toHaveValue("2000");
  await page.locator("#node-dialog-cancel").click();
});

// RED.tabs switches on mouseup only, so the keyboard needs its own handler.
test("the keyboard switches tabs with Enter and Space", async ({ page }) => {
  await openEditor(page);
  await openConfig(page);
  const link = (label) =>
    page.locator(`#${CONFIG_TABS} a`).filter({ hasText: label });
  await link("Security").focus();
  await page.keyboard.press("Enter");
  await expect(page.locator("#node-config-input-password")).toBeVisible();
  await expect(page.locator("#node-config-input-name")).toBeHidden();
  // Screen readers learn the active tab from role and aria-selected.
  await expect(link("Security")).toHaveAttribute("role", "tab");
  await expect(link("Security")).toHaveAttribute("aria-selected", "true");
  await expect(link("Connection")).toHaveAttribute("aria-selected", "false");
  await link("Advanced").focus();
  await page.keyboard.press("Space");
  await expect(page.locator("#node-config-input-removeOnFail")).toBeVisible();
  await expect(page.locator("#node-config-input-password")).toBeHidden();
  await page.locator("#node-config-dialog-cancel").click();
  await expect(page.locator("#node-config-dialog-cancel")).toHaveCount(0);

  await openNodeDialog(page, "bullmq run");
  await page.locator(`#${RUN_TABS} a`).filter({ hasText: "Advanced" }).focus();
  await page.keyboard.press("Enter");
  await expect(page.locator("#node-input-limiterMax")).toBeVisible();
  await expect(page.locator("#node-input-concurrency")).toBeHidden();
  await expect(
    page.locator(`#${RUN_TABS} a`).filter({ hasText: "Advanced" }),
  ).toHaveAttribute("aria-selected", "true");
  await page.locator("#node-dialog-cancel").click();
});

test("opening and cancelling a dialog does not flag the node invalid", async ({
  page,
}) => {
  await openEditor(page);
  const id = `tabside${Date.now().toString(16)}`;
  // The trailing space is valid for the node, but a number input shows it blank.
  await page.evaluate((id) => {
    RED.view.importNodes([
      {
        id,
        type: "bullmq run",
        queue: "",
        limiterMax: "10",
        limiterDuration: "1000 ",
        x: 100,
        y: 100,
        wires: [[]],
      },
    ]);
  }, id);
  const state = () =>
    page.evaluate((id) => {
      const node = RED.nodes.node(id);
      return { valid: node.valid, errors: node.validationErrors };
    }, id);
  const before = await state();
  await page.evaluate((id) => RED.editor.edit(RED.nodes.node(id)), id);
  await expect(page.locator(`#${RUN_TABS} a`)).toHaveCount(2);
  await page.locator("#node-dialog-cancel").click();
  await expect(page.locator("#node-dialog-cancel")).toHaveCount(0);
  expect(await state()).toEqual(before);
  expect(
    await page.evaluate((id) => RED.nodes.node(id).dirty, id),
    "cancel must leave the node unchanged",
  ).not.toBe(true);
});

// Opening a dialog and cancelling must leave the node and its parent subflow
// exactly as they were.
test("opening and cancelling a subflow-scoped dialog leaves the subflow unchanged", async ({
  page,
}) => {
  await openEditor(page);
  const stamp = `tabsub${Date.now().toString(16)}`;
  const queue = await importQueue(page);
  await page.evaluate(
    ([stamp, queue]) => {
      RED.view.importNodes(
        [
          { id: `${stamp}f`, type: "subflow", name: stamp, in: [], out: [] },
          {
            id: `${stamp}w`,
            type: "bullmq run",
            z: `${stamp}f`,
            queue,
            // The trailing space is valid for the node, but a number input
            // shows it blank.
            limiterMax: "10",
            limiterDuration: "1000 ",
            x: 100,
            y: 100,
            wires: [[]],
          },
          {
            id: `${stamp}c`,
            type: "bullmq-queue-server",
            z: `${stamp}f`,
            name: `${stamp}c`,
            backend: "redis",
            deployment: "single",
            address: "127.0.0.1",
            port: "6379",
            removeOnComplete: "1000",
            removeOnFail: "5000",
          },
        ],
        { generateIds: false, addFlow: false },
      );
    },
    [stamp, queue],
  );
  // Put the subflow in a state that revalidating it would change, then expect
  // that state back after each dialog.
  await page.evaluate((stamp) => {
    const subflow = RED.nodes.subflow(`${stamp}f`);
    // The worker is valid as saved, but its dialog reads the blank input.
    RED.nodes.node(`${stamp}w`).valid = true;
    subflow.valid = "untouched";
    subflow.dirty = false;
    subflow.validationErrors = ["untouched"];
  }, stamp);
  const state = () =>
    page.evaluate((id) => {
      const subflow = RED.nodes.subflow(id);
      return {
        valid: subflow.valid,
        dirty: subflow.dirty,
        changed: subflow.changed,
        errors: subflow.validationErrors,
      };
    }, `${stamp}f`);
  const before = await state();

  await page.evaluate((id) => RED.editor.edit(RED.nodes.node(id)), `${stamp}w`);
  await expect(page.locator(`#${RUN_TABS} a`)).toHaveCount(2);
  await page.locator("#node-dialog-cancel").click();
  await expect(page.locator("#node-dialog-cancel")).toHaveCount(0);
  expect(await state(), "worker dialog").toEqual(before);

  await openConfig(page, `${stamp}c`);
  await page.locator("#node-config-dialog-cancel").click();
  await expect(page.locator("#node-config-dialog-cancel")).toHaveCount(0);
  expect(await state(), "config dialog").toEqual(before);
});

// Node-RED marks an input that is not valid. A tab whose pane holds a marked
// input shows an error mark on its label, so the error is not hidden on a tab
// the user is not looking at. The dialog always opens on its first tab.
test("a tab with an invalid setting shows an error mark until the value is fixed", async ({
  page,
}) => {
  await openEditor(page);
  const id = `tabmark${Date.now().toString(16)}`;
  await page.evaluate((id) => {
    RED.view.importNodes([
      {
        id,
        type: "bullmq-queue-server",
        name: id,
        backend: "redis",
        deployment: "single",
        address: "127.0.0.1",
        port: "6379",
        removeOnComplete: "-1",
        removeOnFail: "5000",
      },
    ]);
  }, id);
  await openConfig(page, id);
  const link = (label) =>
    page.locator(`#${CONFIG_TABS} a`).filter({ hasText: label });
  // The first tab is open, and only the tab that holds the error is marked.
  await expect(page.locator("#node-config-input-name")).toBeVisible();
  await expect(link("Advanced")).toHaveClass(/bullmq-tab-error/);
  await expect(link("Connection")).not.toHaveClass(/bullmq-tab-error/);
  await expect(link("Security")).not.toHaveClass(/bullmq-tab-error/);

  await link("Advanced").click();
  // Node-RED validates on change, keyup and paste, and fill sends none of them.
  const keep = page.locator("#node-config-input-removeOnComplete");
  await keep.fill("10");
  await keep.dispatchEvent("change");
  await expect(link("Advanced")).not.toHaveClass(/bullmq-tab-error/);
  await keep.fill("-1");
  await keep.dispatchEvent("change");
  await expect(link("Advanced")).toHaveClass(/bullmq-tab-error/);
  await page.locator("#node-config-dialog-cancel").click();
  await expect(page.locator("#node-config-dialog-cancel")).toHaveCount(0);

  // A worker: a limiter with a max and no duration marks Advanced.
  await openNodeDialog(page, "bullmq run", {
    queue: await importQueue(page),
    limiterMax: "5",
  });
  const runLink = (label) =>
    page.locator(`#${RUN_TABS} a`).filter({ hasText: label });
  await expect(page.locator("#node-input-concurrency")).toBeVisible();
  await expect(runLink("Advanced")).toHaveClass(/bullmq-tab-error/);
  await expect(runLink("General")).not.toHaveClass(/bullmq-tab-error/);
  await page.locator("#node-dialog-cancel").click();
});

test("every BullMQ node type is registered with its edit template and its documented defaults", async ({
  page,
}) => {
  await openEditor(page);
  const types = [
    "bullmq-queue-server",
    "bullmq run",
    "bullmq cmd",
    "bullmq job",
    "bullmq events",
    "bullmq flow",
  ];
  for (const type of types) {
    await expect(
      page.locator(`script[data-template-name="${type}"]`),
      `${type} template`,
    ).toHaveCount(1);
  }
  const registered = await page.evaluate(
    (types) => types.map((type) => Boolean(RED.nodes.getType(type))),
    types,
  );
  expect(registered).toEqual(types.map(() => true));

  // A flow saved before the backend selector or telemetry existed gets these, and the Redis
  // runtime reads the same values when a property is missing.
  const defaults = await page.evaluate(
    () => RED.nodes.getType("bullmq-queue-server").defaults,
  );
  expect(defaults.backend.value).toBe("redis");
  expect(defaults.migrate.value).toBe(true);
  expect(defaults.telemetry.value).toBe(false);
  expect(defaults.telemetryServiceName.value).toBe("");
  expect(defaults.telemetryMetrics.value).toBe(false);
});

test("the config dialog hints the queue name and bounds its numeric inputs", async ({
  page,
}) => {
  await openEditor(page);
  await openConfig(page);
  await expect(page.locator("#node-config-input-name")).toHaveAttribute(
    "placeholder",
    "email-jobs",
  );
  // Telemetry is off in a new config node and its rows stay hidden.
  await openTab(page, CONFIG_TABS, "Advanced");
  await expect(page.locator("#node-config-input-telemetry")).not.toBeChecked();
  const bounds = async (field) => {
    const input = page.locator(`#node-config-input-${field}`);
    return {
      type: await input.getAttribute("type"),
      min: await input.getAttribute("min"),
      step: await input.getAttribute("step"),
    };
  };
  expect(await bounds("removeOnComplete")).toEqual({
    type: "number",
    min: "0",
    step: "1",
  });
  expect(await bounds("removeOnFail")).toEqual({
    type: "number",
    min: "0",
    step: "1",
  });
  expect(await bounds("max")).toEqual({ type: "number", min: "1", step: "1" });
  await page.locator("#node-config-dialog-cancel").click();
});

// Node-RED validates a node when it is imported, and an invalid one gets valid === false: the
// red triangle on the node and on every node that uses the config.
const importedNodeValidity = (page, nodes) =>
  page.evaluate((nodes) => {
    const ids = nodes.map(() => RED.nodes.id());
    RED.view.importNodes(nodes.map((node, i) => ({ id: ids[i], ...node })));
    return ids.map((id) => RED.nodes.node(id).valid);
  }, nodes);

test("@smoke the editor accepts blank or whole-number keep counts and a PostgreSQL pool of one or more, and flags the rest", async ({
  page,
}) => {
  await openEditor(page);
  const config = (props) => ({
    type: "bullmq-queue-server",
    name: "validation",
    backend: "redis",
    deployment: "single",
    address: "127.0.0.1",
    port: "6379",
    removeOnComplete: "1000",
    removeOnFail: "5000",
    ...props,
  });
  const cases = [];
  for (const field of ["removeOnComplete", "removeOnFail"]) {
    for (const [value, valid] of [
      ["", true],
      ["0", true],
      ["25", true],
      ["-1", false],
      ["1.5", false],
      ["abc", false],
    ]) {
      cases.push([
        `${field} ${JSON.stringify(value)}`,
        config({ [field]: value }),
        valid,
      ]);
    }
  }
  for (const [value, valid] of [
    ["", true],
    ["1", true],
    ["5", true],
    ["0", false],
    ["-1", false],
    ["1.5", false],
  ]) {
    cases.push([
      `PostgreSQL pool max ${JSON.stringify(value)}`,
      config({ backend: "postgres", database: "jobs", max: value }),
      valid,
    ]);
  }
  // A flow saved before the pool setting existed has no max at all, or a null one.
  cases.push([
    "PostgreSQL pool max missing",
    config({ backend: "postgres", database: "jobs" }),
    true,
  ]);
  cases.push([
    "PostgreSQL pool max null",
    config({ backend: "postgres", database: "jobs", max: null }),
    true,
  ]);
  const results = await importedNodeValidity(
    page,
    cases.map(([, node]) => node),
  );
  expect(
    Object.fromEntries(
      cases.map(([label], i) => [label, results[i] !== false]),
    ),
  ).toEqual(
    Object.fromEntries(cases.map(([label, , valid]) => [label, valid])),
  );
});

test("@smoke the worker accepts positive whole numbers and a complete limiter pair, and flags the rest", async ({
  page,
}) => {
  await openEditor(page);
  const queue = await importQueue(page);
  const worker = (props) => ({
    type: "bullmq run",
    queue,
    completionMode: "immediate",
    ackTimeout: 300000,
    concurrency: "1",
    maxStartedAttempts: "100",
    limiterMax: "",
    limiterDuration: "",
    ...props,
  });
  const cases = [];
  for (const field of ["concurrency", "maxStartedAttempts"]) {
    for (const [value, valid] of [
      ["3", true],
      ["", false],
      ["0", false],
      ["-1", false],
      ["1.5", false],
    ]) {
      cases.push([
        `${field} ${JSON.stringify(value)}`,
        worker({ [field]: value }),
        valid,
      ]);
    }
  }
  for (const [max, duration, valid] of [
    ["", "", true],
    ["5", "1000", true],
    ["5", "", false],
    ["", "1000", false],
    ["0", "1000", false],
    ["5", "1.5", false],
  ]) {
    cases.push([
      `limiter ${max || "blank"} per ${duration || "blank"}`,
      worker({ limiterMax: max, limiterDuration: duration }),
      valid,
    ]);
  }
  // A Node.js timer longer than 2147483647 ms fires after 1 ms.
  for (const [value, valid] of [
    ["0", true],
    ["2147483647", true],
    ["2147483648", false],
  ]) {
    cases.push([
      `ackTimeout ${value}`,
      worker({ completionMode: "manual", ackTimeout: value }),
      valid,
    ]);
  }
  // Immediate mode ignores the timeout.
  cases.push([
    "ackTimeout 2147483648 in immediate mode",
    worker({ ackTimeout: "2147483648" }),
    true,
  ]);
  const results = await importedNodeValidity(
    page,
    cases.map(([, node]) => node),
  );
  expect(
    Object.fromEntries(
      cases.map(([label], i) => [label, results[i] !== false]),
    ),
  ).toEqual(
    Object.fromEntries(cases.map(([label, , valid]) => [label, valid])),
  );
});

test("the job and events dialogs expose their fields, and the job actions leave out the waiting-children transition", async ({
  page,
}) => {
  await openEditor(page);
  await openNodeDialog(page, "bullmq job");
  await expect(page.locator("#node-input-action")).toBeVisible();
  const actions = await page
    .locator("#node-input-action option")
    .evaluateAll((options) => options.map((option) => option.value));
  expect(actions).toContain("complete");
  expect(actions).toContain("moveToDelayed");
  expect(actions).not.toContain("moveToWaitingChildren");
  await page.locator("#node-dialog-cancel").click();
  await expect(page.locator("#node-dialog-cancel")).toHaveCount(0);

  await openNodeDialog(page, "bullmq events");
  await expect(page.locator("#node-input-events")).toBeVisible();
  await page.locator("#node-dialog-cancel").click();
});
