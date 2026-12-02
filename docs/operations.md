# Operations Guide (`db-branch-rt-mongodb`)

## 1. Signing Keys and Release Packaging

Release signing requires OpenSSL 3+ with Ed25519 support and private keys readable only by the owner (`0600`). Keep private keys strictly outside the Git working tree (`*.pem` and `*.key` are ignored in `.gitignore`).

```bash
openssl genpkey -algorithm ED25519 -out /secure/path/rt-mongodb.pem
chmod 600 /secure/path/rt-mongodb.pem
openssl pkey -in /secure/path/rt-mongodb.pem -pubout -outform DER | tail -c 32 | base64 > db-branch-rt-2026-1.pub
```

Produce signed release archives and `SHA256SUMS`:

```bash
make release VERSION=0.1.0 SIGNING_KEY=/secure/path/rt-mongodb.pem SIGNING_KEY_ID=db-branch-rt-2026-1
```

Build a Debian package (`.deb`):

```bash
make deb VERSION=0.1.0 GOARCH=amd64 SIGNING_KEY=/secure/path/rt-mongodb.pem SIGNING_KEY_ID=db-branch-rt-2026-1
```

### Rotating a Signing Key

1. Generate a new Ed25519 key pair under a new `<new_key_id>`.
2. Install `/etc/db-branch/trusted-keys/<new_key_id>.pub` (`0644`, `root:root`) or register via `db-branch module trust add`.
3. Rebuild and publish signed artifacts with the new key.
4. Remove the compromised `/etc/db-branch/trusted-keys/<old_key_id>.pub` across all cluster nodes.

## 2. Connecting Clients (`mongodb://` and `mongosh`)

`db-branch branch connect <branch>` returns a connection string formatted with:

```text
mongodb://<branch_user>:<branch_password>@<host>:<port>/?authSource=admin&directConnection=true
```

Always keep `?authSource=admin&directConnection=true` so drivers and `mongosh` authenticate against `admin` and connect directly to the single-node instance without attempting external replica-set discovery across private hostnames:

```bash
mongosh "mongodb://<branch_user>:<branch_password>@<host>:<port>/mydb?authSource=admin&directConnection=true"
```

Branch users hold `readWriteAnyDatabase` and `dbAdminAnyDatabase` on `admin` and cannot create users (`createUser`) or modify cluster roles.

## 3. Refreshing Verifiable MongoDB Catalog Entries

To audit `catalog_data.go` against live `https://downloads.mongodb.org/full.json` and verify `.tgz.sig` signatures offline against `keys/mongodb-*.asc`:

```bash
go test -tags live -v -run TestLiveMongoDBFeed ./...
# Or verify every catalog entry tarball (downloads ~1.5 GB):
DBB_LIVE_ALL=1 go test -tags live -v -run TestLiveMongoDBFeed ./...
```

## 4. Troubleshooting

- **Crash consistency (`VerifyCleanShutdown`)**: `VerifyCleanShutdown` scans `StateDir/log/mongod.log` for MongoDB's clean exit marker (`"exitCode":0`) and rejects stale `mongod.lock` files. If `mongod` terminated abnormally (`SIGKILL`), `db-branch` triggers WiredTiger recovery on next start or snapshot restore.
- **Upgrade rejected (`CheckUpgradePath`)**: Major/rapid upgrades (`7.0 -> 8.0`, `8.0 -> 8.3`, `8.0 -> 9.0`) and downgrades are refused (`FAILED_PRECONDITION`). Upgrade only within the same series (`x.y.a -> x.y.b` where `b > a`).
- **Systemd `unixDomainSocket` disabled**: Because `db-branch` core currently configures `RuntimeDirectoryMode=0750` (`root:root`) on `/run/db-branch-rt`, `mongod` disables UNIX domain sockets and serves strictly via TCP.
