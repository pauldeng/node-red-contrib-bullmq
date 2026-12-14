# Security Policy

## Supported Versions

We provide security fixes for the latest published major version of `@pauldeng/node-red-contrib-bullmq`.

## Reporting A Vulnerability

Report security issues privately through GitHub Security Advisories:

<https://github.com/pauldeng/node-red-contrib-bullmq/security/advisories>

Do not open a public issue for a suspected credential exposure, remote execution path, flaw in Redis credential handling, TLS verification bypass, or queue or job data leak.

## Sensitive Data Rules

- Keep Redis, Sentinel, and MemoryDB credentials in Node-RED credentials or environment variables.
- Do not put real secrets in examples, docs, logs, snapshots, or fixtures.
- Do not expose BullMQ lock tokens in Node-RED messages.
- Do not commit TLS private keys, unless they are clearly disposable local test fixtures.
