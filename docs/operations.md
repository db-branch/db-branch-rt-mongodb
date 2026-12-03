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

`db-branch connect <branch>` and `db-branch branch dsn <branch>` return a connection string formatted with:

```text
mongodb://<branch_user>:<branch_password>@<host>:<port>/?authSource=admin&directConnection=true
```

Always keep `?authSource=admin&directConnection=true` so drivers and `mongosh` authenticate against `admin` and connect directly to the single-node replica set instance without attempting external replica-set discovery across private hostnames or non-routable replica-set member names:

```bash
mongosh "$(db-branch branch dsn <branch>)"
# Or targeting a specific database:
mongosh "mongodb://<branch_user>:<branch_password>@<host>:<port>/mydb?authSource=admin&directConnection=true"
```

Branch users hold `readWriteAnyDatabase` and `dbAdminAnyDatabase` on `admin` and cannot create users (`createUser`) or modify cluster roles.

## 3. Cluster Operations

- **Cluster-wide installation & upgrades**: `sudo db-branch module install github.com/db-branch/db-branch-rt-mongodb@v<version> --trust-key sha256:<fingerprint>` (add `--upgrade` when upgrading) distributes the release archive across all cluster nodes and reloads agents automatically. Verify convergence with `db-branch module list` (all nodes must show `current=true` and matching versions; otherwise nodes return `503 modules_pending`).
- **Base replication & placement**: Bases created on one node replicate their ZFS snapshots to replica nodes (`db-branch base replicas <base> all|<node1>,<node2>`). Branches can be placed on any node holding the base (`db-branch branch create <name> --base <base> --node <node>`).
- **Leader failover & branch recreation**: Because each branch runs as an independent single-node replica set (`rs-<id>`) on its hosting node, Raft leader failover does not interrupt running branches on surviving nodes. If a hosting node is lost, run `db-branch branch recreate <name> [--node <target>]` to re-clone from a surviving base replica.
- **Safe module removal**: Delete all MongoDB bases and branches first (`409 in_use` blocks removal while any base or branch uses `mongodb`), then run `sudo db-branch module remove rt-mongodb` followed by `sudo db-branch module forget rt-mongodb` once all nodes have unloaded it.

## 4. Refreshing Verifiable MongoDB Catalog Entries

To audit `catalog_data.go` against live `https://downloads.mongodb.org/full.json` and verify `.tgz.sig` signatures offline against `keys/mongodb-*.asc`:

```bash
go test -tags live -v -run TestLiveMongoDBFeed ./...
# Or verify every catalog entry tarball (downloads ~1.5 GB):
DBB_LIVE_ALL=1 go test -tags live -v -run TestLiveMongoDBFeed ./...
```

## 5. Troubleshooting

- **Crash consistency (`VerifyCleanShutdown`)**: `VerifyCleanShutdown` scans `StateDir/log/mongod.log` for MongoDB's clean exit marker (`"exitCode":0`) and rejects stale `mongod.lock` files. If `mongod` terminated abnormally (`SIGKILL`), `db-branch` triggers WiredTiger recovery on next start or snapshot restore.
- **Upgrade rejected (`CheckUpgradePath`)**: Major/rapid upgrades (`7.0 -> 8.0`, `8.0 -> 8.3`, `8.0 -> 9.0`) and downgrades are refused (`FAILED_PRECONDITION`). Upgrade only within the same series (`x.y.a -> x.y.b` where `b > a`) using `db-branch branch upgrade <branch> --runtime mongodb@<version>`.
- **UNIX socket only for transient setup starts**: The regular `mongod` start keeps `net.unixDomainSocket.enabled: false` (a `/run/db-branch-rt/mongodb/<id>/mongodb-<port>.sock` path can exceed Linux's 107-byte `sun_path` limit) and clients connect over TCP (`127.0.0.1` / `Bind`). Short-lived setup starts (`Initialize`, `PrepareClone`, `CreateUser` while stopped) instead listen on a UNIX socket only (`net.bindIp` is the socket path, mode `0700`) in a private `0700` directory created under the run/state directory (or the temp directory when the path would be too long) and removed afterwards, so other OS users cannot reach them. The one exception is the replica-set initiation step, which needs TCP; it runs with authorization enforced and only after the internal admin exists.
