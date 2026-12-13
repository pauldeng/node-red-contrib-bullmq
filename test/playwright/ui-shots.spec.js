"use strict";

// Screenshots for a human to review the package's editor UIs at three window sizes. Runs only when
// UI_SCREENSHOT_DIR is set; it asserts nothing beyond opening each dialog. Password inputs are
// masked. Files: <WxH>-<node>-<variant>.png (a node's help: <WxH>-<node>-help.png).
const fs = require("node:fs");
const { expect, test } = require("@playwright/test");

const dir = process.env.UI_SCREENSHOT_DIR;
const SIZES = [
  [1280, 800],
  [1920, 1080],
  [2560, 1440],
];
const NODES = [
  "bullmq cmd",
  "bullmq run",
  "bullmq job",
  "bullmq events",
  "bullmq flow",
];

test.skip(!dir, "set UI_SCREENSHOT_DIR to take the review screenshots");

for (const [width, height] of SIZES) {
  test(`editor UIs at ${width}x${height}`, async ({ page }) => {
    fs.mkdirSync(dir, { recursive: true });
    const shot = (name) =>
      page.screenshot({
        path: `${dir}/${width}x${height}-${name.replace(/ /g, "-")}.png`,
        mask: [page.locator('input[type="password"]')],
      });
    await page.setViewportSize({ width, height });
    await page.goto("/");
    await expect(
      page.locator('.red-ui-palette-node[data-palette-type="bullmq cmd"]'),
    ).toHaveCount(1);
    await expect(page.locator("#red-ui-loading-progress")).toBeHidden();

    // The Help tab alone in the sidebar, scrolled in parts: -help-1, -help-2, ...
    const help = async (type) => {
      await page.evaluate((t) => {
        RED.sidebar.show("help");
        RED.sidebar.help.show(t);
      }, type);
      const body = page.locator(".red-ui-help:visible").first();
      await expect(body).toBeVisible();
      await expect(body).toContainText(type);
      const scroller = (target) =>
        target.evaluateHandle((el) => {
          let node = el.parentElement;
          while (node && node.scrollHeight <= node.clientHeight + 1) {
            node = node.parentElement;
          }
          return node;
        });
      const holder = await scroller(body);
      const [height, view] = await holder.evaluate((el) => [
        el.scrollHeight,
        el.clientHeight,
      ]);
      // Parts overlap by 80 px, so no line is lost at a boundary.
      const step = view - 80;
      for (let part = 0; part * step < height - 80; part++) {
        await holder.evaluate((el, top) => (el.scrollTop = top), part * step);
        await shot(`${type}-help-${part + 1}`);
      }
    };
    const configDialog = async (variant, prepare) => {
      await page.evaluate(() =>
        RED.editor.editConfig("", "bullmq-queue-server", "_ADD_"),
      );
      await expect(page.locator("#node-config-input-backend")).toBeVisible();
      await page.locator("#node-config-dialog-ok").click({ trial: true });
      await prepare();
      // One shot per tab.
      for (const tab of ["Connection", "Security", "Advanced"]) {
        await page
          .locator("#bullmq-config-tabs a")
          .filter({ hasText: tab })
          .click();
        await shot(`bullmq-queue-server-${variant}-${tab.toLowerCase()}`);
      }
      await page.locator("#node-config-dialog-cancel").click();
      await expect(page.locator("#node-config-dialog-cancel")).toHaveCount(0);
    };
    const tls = page.locator("#node-config-input-tls");

    await configDialog("redis", async () => {});
    await configDialog("redis-tls", async () => {
      await page
        .locator("#bullmq-config-tabs a")
        .filter({ hasText: "Security" })
        .click();
      await tls.check();
    });
    await configDialog("redis-sentinel", () =>
      page.locator("#node-config-input-deployment").selectOption("sentinel"),
    );
    await configDialog("postgres", () =>
      page.locator("#node-config-input-backend").selectOption("postgres"),
    );
    await configDialog("postgres-tls", async () => {
      await page.locator("#node-config-input-backend").selectOption("postgres");
      await page
        .locator("#bullmq-config-tabs a")
        .filter({ hasText: "Security" })
        .click();
      await tls.check();
    });

    const nodeDialog = async (type, variant, prepare) => {
      await page.evaluate((t) => {
        const def = RED.nodes.getType(t);
        const node = {
          id: RED.nodes.id(),
          type: t,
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
        RED.nodes.add(node);
        RED.editor.edit(node);
      }, type);
      await expect(page.locator("#node-dialog-ok")).toBeVisible();
      // The tray slides in: a trial click waits until its button is stable and not covered.
      await page.locator("#node-dialog-ok").click({ trial: true });
      await prepare?.();
      if (type === "bullmq run") {
        for (const tab of ["General", "Advanced"]) {
          await page
            .locator("#bullmq-run-tabs a")
            .filter({ hasText: tab })
            .click();
          await shot(`${type}-${variant}-${tab.toLowerCase()}`);
        }
      } else {
        await shot(`${type}-${variant}`);
      }
      await page.locator("#node-dialog-cancel").click();
      await expect(page.locator("#node-dialog-cancel")).toHaveCount(0);
    };
    for (const type of NODES) {
      await nodeDialog(type, type === "bullmq run" ? "immediate" : "default");
      if (type === "bullmq run") {
        await nodeDialog(type, "manual", () =>
          page.locator("#node-input-completionMode").selectOption("manual"),
        );
      }
    }
    // Only now: the Information and Debug tabs go, so Help has the whole sidebar.
    await page.evaluate(() => {
      RED.sidebar.removeTab("debug");
      RED.sidebar.removeTab("info");
    });
    for (const type of ["bullmq-queue-server", ...NODES]) {
      await help(type);
    }
  });
}
