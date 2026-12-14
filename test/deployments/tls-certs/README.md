# Local TLS test certificates

These files are self-signed material for the Docker TLS fixtures only
(`single-tls`, `cluster-tls`, `sentinel-tls`, `postgres-tls`). We committed
them on purpose, and `docs/RULES.md` allows this. They give access to nothing.
The package does not ship them (`package.json` `files` excludes `test/`). You
can regenerate them at any time.

`redis.key` is a private key, so a repository secret scanner will flag it.
That finding is expected and is not a leak. Do not replace these with anything
that a real CA issued. Do not reuse them outside these fixtures.

The Docker topology fixtures disable certificate verification because the
certificate is self-signed. The dedicated PostgreSQL TLS integration test
passes `ca.crt` through Node-RED credentials and verifies it with
`rejectUnauthorized: true`. AWS MemoryDB covers the same verified path for
Redis.
