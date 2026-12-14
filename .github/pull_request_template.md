<!-- markdownlint-disable-file MD041 -- GitHub inserts this template into the pull request body, under its own title. -->

## Summary

Describe the change and the affected Node-RED nodes or docs.

## Verification

- [ ] `npm test`
- [ ] `npm run test:playwright` for editor changes
- [ ] `npm run test:deployments` for Redis deployment changes
- [ ] `npm audit --omit=dev --audit-level=moderate` for dependency changes that affect the release
- [ ] `npm pack --dry-run` for changes to the release package

## Documentation

- [ ] I updated the README, node help, examples, and docs if public behavior changed
- [ ] I did not add Redis, Sentinel, or MemoryDB secrets
