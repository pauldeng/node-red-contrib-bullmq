# Change Workflow

[RULES.md](RULES.md) has the constraints that apply to every change. This file is the procedure.

## Behavior Changes

1. Read `GOAL.md` if present, then the owning file and test in [REFERENCE_MAP.md](REFERENCE_MAP.md).
2. Add or update the smallest failing test.
3. Run the focused test. Confirm that it fails as expected.
4. Make the smallest change that passes the test.
5. Run the focused test. Then run `npm test && npm run format:check && npm run lint:md`.
6. If public behavior changes, update the README, the node help text, and the relevant `docs/` file.

## Connection Changes

Update [CONNECTIONS.md](CONNECTIONS.md). Update the live config tests in `test/integration-standalone.test.js` (a rejected config node, a tolerated setting, a producer that fails fast). Update `test/connections.test.js` for the Redis descriptors that no local store can show. If the Docker deployment matrix is available, run it (see [TESTING.md](TESTING.md)). It covers the Redis topologies and both PostgreSQL fixtures.

Check on both backends each change that touches shared connection code. The backends divide ownership differently. This package creates Redis connections. BullMQ owns PostgreSQL connections. `test/redis-characterization.test.js` catches drift in the Redis descriptors and options. Do not edit it. It must pass. `npm run test:integration` runs the backend-neutral flows against both stores.

## Scheduler Changes

Update the scheduler tests in `test/integration-standalone.test.js`. Native Job Scheduler lookup and removal must continue to use exact scheduler ids.

## Editor Changes

Update `bull-queue.html`. Update the help-text contract in `test/editor-contract.test.js`. Update the Playwright coverage (`test/playwright/editor.spec.js`).
