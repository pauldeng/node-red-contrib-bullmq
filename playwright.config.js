"use strict";

const { defineConfig } = require("@playwright/test");

module.exports = defineConfig({
  testDir: "test/playwright",
  timeout: 30000,
  use: {
    baseURL: "http://127.0.0.1:18889",
    trace: "on-first-retry",
  },
  webServer: {
    command: "node test/playwright/start-node-red.js",
    url: "http://127.0.0.1:18889",
    reuseExistingServer: false,
    // SIGTERM first (then SIGKILL after 10 s) so Node-RED exits normally and V8 writes coverage.
    gracefulShutdown: { signal: "SIGTERM", timeout: 10000 },
    timeout: 30000,
  },
});
