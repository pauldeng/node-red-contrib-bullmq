const fs = require("node:fs");
const path = require("node:path");
const { expect, test } = require("@playwright/test");

// Raw V8 coverage of the editor scripts, one file per test, read by
// scripts/check-editor-coverage.js. Node-RED injects the node scripts
// dynamically, so they have no URL: reportAnonymousScripts is required.
// Playwright empties test-results on start, so this lives under coverage/.
const COVERAGE_DIR = path.join(__dirname, "../../coverage/editor-raw");

test.beforeEach(async ({ page }) => {
  await page.coverage.startJSCoverage({
    reportAnonymousScripts: true,
    resetOnNavigation: false,
  });
});

test.afterEach(async ({ page }, testInfo) => {
  const entries = await page.coverage.stopJSCoverage();
  fs.mkdirSync(COVERAGE_DIR, { recursive: true });
  fs.writeFileSync(
    path.join(COVERAGE_DIR, `${testInfo.testId}.json`),
    JSON.stringify(entries.filter((entry) => entry.source?.includes("bullmq"))),
  );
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
  await expect(page.locator(".bull-db-row")).toBeHidden();
  await page.locator("#node-config-input-deployment").selectOption("sentinel");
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

  await expect(page.locator("#node-config-input-telemetry")).toBeVisible();
  await expect(
    page.locator("#node-config-input-telemetryServiceName"),
  ).toBeHidden();
  await expect(
    page.locator("#node-config-input-telemetryMetrics"),
  ).toBeHidden();

  await page.locator("#node-config-input-name").fill("telemetry-queue");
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
  await expect(page.locator("#node-config-input-removeOnComplete")).toHaveValue(
    "1000",
  );
  await expect(page.locator("#node-config-input-removeOnFail")).toHaveValue(
    "5000",
  );

  // Rejecting -1 or 1.5 is deliberately NOT asserted here. Node-RED only adds
  // its input-error class once the dialog's own change/keyup handlers are
  // attached, so racing them made this test fail about one run in three. The
  // same guarantee is pinned deterministically instead: editor-contract
  // asserts both fields declare validate: validateKeepCount, and
  // connections.test.js asserts the runtime rejects a negative count.

  await page.locator("#node-config-input-name").fill("retention-queue");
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
  await expect(page.locator("#node-config-input-prefix")).toBeVisible();
  await expect(page.locator("#node-config-input-database")).toBeHidden();
  await expect(page.locator("#node-config-input-port")).toHaveValue("6379");

  await page.locator("#node-config-input-backend").selectOption("postgres");

  // Redis-shaped rows give way to the database rows; host and port are shared
  // and must stay, since PostgreSQL needs them too.
  await expect(page.locator("#node-config-input-deployment")).toBeHidden();
  await expect(page.locator("#node-config-input-prefix")).toBeHidden();
  await expect(page.locator("#node-config-input-db")).toBeHidden();
  await expect(page.locator("#node-config-input-address")).toBeVisible();
  await expect(page.locator("#node-config-input-port")).toBeVisible();
  await expect(page.locator("#node-config-input-database")).toBeVisible();
  await expect(page.locator("#node-config-input-schema")).toBeVisible();
  await expect(page.locator("#node-config-input-max")).toBeVisible();
  await expect(page.locator("#node-config-input-migrate")).toBeVisible();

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
  await page.locator("#node-config-input-schema").fill("jobs");
  await page.locator("#node-config-input-max").fill("4");
  await page.locator("#node-config-input-migrate").uncheck();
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
  await expect(page.locator("#node-config-input-schema")).toHaveValue("jobs");
  await expect(page.locator("#node-config-input-max")).toHaveValue("4");
  await expect(page.locator("#node-config-input-migrate")).not.toBeChecked();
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
  await page.locator("#node-config-input-max").fill("0");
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
    await expect(box).toBeVisible();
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
