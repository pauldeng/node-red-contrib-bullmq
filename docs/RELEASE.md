# Release Guide

Use this checklist to publish `@pauldeng/node-red-contrib-bullmq` to npm and the
Node-RED Flow Library. It follows current (2025-2026) supply-chain practice.

Publishing uses **npm trusted publishing (OIDC)** from GitHub Actions. There is
no long-lived `NPM_TOKEN`. The release workflow creates a short-lived OIDC
credential for each run. It also attaches build provenance automatically. npm
revoked classic npm tokens in December 2025. Only granular tokens remain. This
guide uses a granular token only for the one-time first publish.

## 1. Preflight

1. Confirm `package.json` has the intended `version` and the name `@pauldeng/node-red-contrib-bullmq`.
2. Confirm the GitHub repository is `https://github.com/pauldeng/node-red-contrib-bullmq`.
3. Confirm BullMQ is pinned to exactly `6.9.3`.
4. Confirm no examples, docs, fixtures, or logs contain Redis, Sentinel, MemoryDB, or PostgreSQL secrets. A shipped example flow carries no password, CA, or client key at all.
5. Confirm `pg` is an exact-pinned dependency, like `bullmq` and `ioredis`, and is not a peer dependency.
6. Update `CHANGELOG.md` for the new version.
7. Before you tag a major version, confirm that `CHANGELOG.md` names every breaking change. Confirm that `docs/MIGRATION.md` covers the upgrade path.

## 2. Local verification

```sh
npm ci
npm run test:full                         # all tiers: unit, live Docker, editor, coverage (the publish workflow runs test:ci)
npm run format:check                      # prettier gate
npm run lint:md                           # markdown lint gate
npm run validate                          # Node-RED scorecard preflight (node-red-dev)
npm audit --omit=dev --audit-level=moderate
npm pack --dry-run                        # confirm the tarball is clean
```

Confirm that BullMQ resolves `pg` from its own location in a packed install. BullMQ loads `pg` with its own `require`. This is the check that matters. Run:

```sh
d=$(mktemp -d) && t=$(npm pack --silent --pack-destination "$d") && (cd "$d" && npm init -y >/dev/null && npm install --ignore-scripts "./$t" >/dev/null && node -e "const p=require('path'),r=require.resolve,o=p.dirname(r('@pauldeng/node-red-contrib-bullmq/package.json')),b=p.dirname(r('bullmq/package.json',{paths:[o]}));console.log(require(r('pg/package.json',{paths:[b]})).version)")
```

The command must print `8.23.1`.

For deployment changes, also run the Docker matrix. It covers the Redis
topologies and the `postgres-plain` and `postgres-tls` fixtures:

```sh
npm run test:deployments
```

For backend changes, also run the live backend suites. `npm run test:integration`
covers both backends if Docker is available. If Docker is not available, it
reports a reason. The PostgreSQL schema and TLS suites are separate:

```sh
npm run test:integration
BULLMQ_INTEGRATION_POSTGRES=1 node --test test/integration-postgres.test.js
BULLMQ_INTEGRATION_POSTGRES=1 node --test test/integration-postgres-tls.test.js
```

MemoryDB verification is opt-in and uses environment variables only:

```sh
MEMORYDB_ENABLED=1 npm run test:deployments
```

## 3. One-time account and repository setup

Do these once, before the first release.

### npm account

- [ ] Enable 2FA for authorization and writes: `npm profile enable-2fa auth-and-writes`.
- [ ] Make sure that the `@pauldeng` scope exists and that you can publish under it.
- [ ] Create a short-lived **granular** access token (write scope, this package only) for the one-time first publish in step 4.

### GitHub repository settings

- [ ] Add a **Branch ruleset** on `master` (Settings -> Rules -> Rulesets). Require a pull request with at least one review. Require the CI status checks to pass. Block force pushes. Restrict deletions. Optionally require linear history and signed commits.
- [ ] In **Code security and analysis** (Settings), enable Dependabot alerts, Dependabot security updates, secret scanning, push protection, and private vulnerability reporting.
- [ ] In **Workflow permissions** (Settings -> Actions -> General), set the default `GITHUB_TOKEN` to read-only.
- [ ] **CodeQL**: enable Code scanning "default setup" in the Security tab.
- [ ] Create the **`release` environment** (Settings -> Environments -> New environment -> `release`). Add yourself as a required reviewer, so that `publish.yml` waits for manual approval.

## 4. First publish (one time, manual)

You can configure trusted publishing only on a package that exists. Publish
v1.0.0 manually first.

```sh
npm publish --access public      # authenticated with the granular token + 2FA
```

After you publish, inspect the npm package page and verify the README, badges,
license, repository link, and tarball contents.

## 5. Configure trusted publishing

Open npmjs.com -> the package -> Settings -> Trusted Publisher. Then do these steps:

- [ ] Add a GitHub Actions publisher with these values: owner `pauldeng`, repository `node-red-contrib-bullmq`, workflow filename `publish.yml` (case-sensitive), optional environment `release`.
- [ ] Set the package to "Require two-factor authentication and disallow tokens".
- [ ] Revoke the temporary granular token from step 3.

## 6. Subsequent releases (automated)

For every release after the first:

1. Bump the version and tag it. Use a signed tag if possible. Run:

   ```sh
   npm version <patch|minor|major>
   git push --follow-tags
   ```

2. Create a **GitHub Release** for the new tag. When you publish the release, it triggers `.github/workflows/publish.yml`.
3. When GitHub asks, approve the `release` environment deployment.
4. The workflow publishes to npm over OIDC with provenance. It does not need a token.
5. The workflow attaches the published `.tgz` and its `.sha256` to the GitHub Release. They are the same bytes that it sent to npm.

Confirm that `npm view @pauldeng/node-red-contrib-bullmq` shows the new version.
Confirm that the npm page shows the green provenance badge.

## 7. Node-RED Flow Library

The Flow Library indexes npm, but you must submit a package **manually** (since April 2020).
It fully supports scoped packages and lists them.

- [ ] First time: submit package `@pauldeng/node-red-contrib-bullmq` with the `+` button at <https://flows.nodered.org/add/node>.
- [ ] For later versions: use the "request refresh" link on the package's library page (visible after login).

## 8. Optional

- [ ] Self-certify the OpenSSF Best Practices badge at <https://www.bestpractices.dev>.
