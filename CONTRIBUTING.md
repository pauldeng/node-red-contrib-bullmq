# Contributing

## Development Setup

Use Node.js 24 or newer. This version is the minimum for the published package and for local development. Install from the lockfile:

```sh
npm ci
```

## Before Opening A Pull Request

```sh
npm test && npm run format:check && npm run lint:md
```

All three commands must pass in CI. For editor changes, also run `npm run test:playwright`. For Redis deployment changes, also run `npm run test:deployments`. To see what each suite covers and how to run the opt-in MemoryDB path, see [docs/TESTING.md](docs/TESTING.md).

## Rules And Workflow

- [docs/RULES.md](docs/RULES.md) — constraints that you must not break: BullMQ v6 node types, pinned dependencies, secret handling, scheduler ids, cluster prefixes.
- [docs/CHANGE_WORKFLOW.md](docs/CHANGE_WORKFLOW.md) — the test-first loop, and what to update for connection, scheduler, and editor changes.
- [docs/REFERENCE_MAP.md](docs/REFERENCE_MAP.md) — which source file and which test own a given behavior.

When public behavior changes, update the README, the Node-RED help text in `bull-queue.html`, and the relevant file in `docs/`.
