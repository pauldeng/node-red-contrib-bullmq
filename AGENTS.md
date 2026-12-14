# Agent Guide

BullMQ v6 job queue nodes for Node-RED, backed by Redis or PostgreSQL. Version 3 has breaking changes. It does not accept Bull v4 or BullMQ v5 compatibility aliases.

## Before Any Change

- `docs/RULES.md` — hard constraints. If you break one, you break a released contract or leak a secret.
- `docs/CHANGE_WORKFLOW.md` — the test-first loop and what to update for each kind of change.
- `docs/REFERENCE_MAP.md` — which source file and which test own a given behavior.
- `GOAL.md` — the active objective, if it exists. It is a local file that git ignores, so it can be missing.

## Verify

```sh
npm test && npm run format:check && npm run lint:md
```

All three commands must pass in CI on every pull request. Run them for every change, as a minimum. Editor changes also need Playwright. Redis deployment changes also need the Docker topology matrix. For the commands and the expected coverage, see `docs/TESTING.md`.

## Deeper Reference

| When you are working on                  | Read                      |
| ---------------------------------------- | ------------------------- |
| runtime boundaries, resource ownership   | `docs/ARCHITECTURE.md`    |
| public node contracts and message shapes | `docs/NODE_GUIDE.md`      |
| `msg.cmd` behavior                       | `docs/COMMANDS.md`        |
| backend choice, TLS, cluster, sentinel   | `docs/CONNECTIONS.md`     |
| OpenTelemetry tracing and metrics        | `docs/TELEMETRY.md`       |
| tests and verification                   | `docs/TESTING.md`         |
| upgrading from older package versions    | `docs/MIGRATION.md`       |
| a reported failure                       | `docs/TROUBLESHOOTING.md` |
| publishing                               | `docs/RELEASE.md`         |
