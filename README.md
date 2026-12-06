# db-branch-rt-mongodb

MongoDB Community Server as a [db-branch](https://github.com/db-branch/db-branch) **runtime module** (Apache-2.0, free/open): with it, `db-branch` branches MongoDB instances using copy-on-write ZFS snapshots and clones, per-branch non-admin logins, crash-consistent live freeze (`fsyncLock` / `fsyncUnlock`), same-series upgrades, and source dumps (`db-branch base refresh`).

## Overview

A runtime module runs as an unprivileged OS user (`db-branch-rt-mongodb`) and communicates with `db-branch` over gRPC (`pkg/ext/proto/runtime/v1`). `db-branch` manages ZFS snapshots/clones and runs `mongod` under systemd (`db-branch-rt@<instance>.service`), so the module never receives `root` or `systemctl` privileges.

| Property | Value |
|---|---|
| Engine | `mongodb` |
| Protocol | `mongodb` (primary) |
| Capabilities | `checkpoints`, `live_freeze`, `upgrade`, `source_dump` |
| Unsupported capabilities | `query` (MongoDB has no SQL), `branch_merge`, `history_record`, `update_stats`, `instance_metrics` |
| ZFS properties | `recordsize=16K`, `compression=lz4` |
| OS user | `db-branch-rt-mongodb` |
| Module path | `/usr/lib/db-branch/runtimes/mongodb/` |
| Runtime path | `/var/lib/db-branch/runtimes/mongodb/<version>/bin/mongod` |
| Stop behavior | `Quiesce` runs admin `shutdown`; `KillMode=mixed` with `TimeoutStopSec=120` |

## Supported MongoDB Versions

Only official **MongoDB Community Server** Linux archives from `fastdl.mongodb.org` are listed in the signed catalog. Every release entry is verified offline against pinned MongoDB OpenPGP release signing keys (`.tgz.sig`) and recorded by SHA-256 digest and exact byte size:

| Series | Catalog Version | Platform Support | Support Status / Rationale |
|---|---|---|---|
| **9.0 LTS** | `9.0.8` | `amd64`/`arm64` on `ubuntu-24.04`, `ubuntu-26.04` | Current Major LTS (EOL Oct 2031) |
| **8.3** | `8.3.17` | `amd64`/`arm64` on `ubuntu-24.04` | Rapid / Innovation release (May 2026) |
| **8.0 LTS** | `8.0.38`, `8.0.37` | `amd64`/`arm64` on `ubuntu-24.04` | Long Term Support LTS (EOL Oct 2029) |
| **7.0 LTS** | `7.0.48` | `amd64`/`arm64` on `ubuntu-24.04`, `ubuntu-22.04` | Long Term Support LTS (EOL Aug 2027; uses `ubuntu2204` archive, runs on Ubuntu 24.04) |

Versions older than `7.0` (e.g. `6.0`, EOL Jul 2025) and intermediate rapid releases without an active upstream target are excluded.

### Pinned MongoDB PGP Release Signing Keys

The embedded keyring (`keys/mongodb-7.0.asc`, `keys/mongodb-8.0.asc`, `keys/mongodb-9.asc`) enforces per-series primary fingerprints:

| Series | Key File | Primary Fingerprint |
|---|---|---|
| `7.0` | `keys/mongodb-7.0.asc` | `E58830201F7DD82CD808AA84160D26BB1785BA38` |
| `8.0`, `8.3` | `keys/mongodb-8.0.asc` | `4B0752C1BCA238C0B4EE14DC41DE058A4E7DCA05` |
| `9.0` | `keys/mongodb-9.asc` | `B3B42B6C39E5CDDEC0A27E3CF366D55B602E502D` |

Expired upstream public keys signed in the past are accepted only when the signature's own timestamp proves it was created within the key's historical validity window (`signatureCreationTime <= keyExpiry`), while future-dated signatures are rejected.

## SSPL License Notice

**`db-branch-rt-mongodb` is licensed under Apache-2.0 and does not bundle, mirror, or redistribute any MongoDB server or Database Tools (`mongodump` / `mongorestore`) binaries.**

- `db-branch` downloads official MongoDB Community Server tarballs directly from `fastdl.mongodb.org` onto the operator's host for self-hosted execution.
- `DumpSource` and `Load` implement the `mongodump --archive` binary wire/archive format natively in Go via `mongo-driver/v2`, so no SSPL tools need to be bundled or installed.
- Before adopting MongoDB Community Server (licensed under SSPLv1) in a hosted service or SaaS offering, ensure your deployment complies with the Server Side Public License (SSPL).

## Architecture & Guarantees

1. **Crash-consistent ZFS snapshots**: WiredTiger data and write-ahead journal reside inside the same ZFS dataset (`DataDir`). `PreFreeze` acquires MongoDB `fsyncLock` and `PostFreeze` calls `fsyncUnlock`, while branching from an existing checkpoint does not require stopping the running base.
2. **Replica-set and standalone modes**:
   - **Single-node replica set (default)**: Managed instances run with `replSetName: "rs-<instance-id>"`, enabling MongoDB multi-document ACID transactions and change streams out of the box. When cloning (`PrepareClone`), the module clears inherited non-admin users, drops `local` (oplog & old `system.replset`), rotates the internal `__db_branch_admin` password, and re-initiates a distinct replica set name (`rs-<clone-id>`).
   - **Standalone bases**: When an imported base contains no replica-set configuration (`local.system.replset` count is 0), `PrepareClone` records `.db-branch-standalone` in `DataDir` and omits `replication.replSetName`.
3. **Authentication & branch isolation**:
   - Authentication (`authorization: enabled`) and internal `keyFile` are enforced in both modes (`javascriptEnabled: false`).
   - Per-branch non-admin accounts receive `readWriteAnyDatabase` and `dbAdminAnyDatabase` on `admin` (without `userAdminAnyDatabase` or `root`).
   - `PrepareClone` revokes non-admin users inherited from parent checkpoints before `CreateUser` issues the clone's dedicated credentials.
4. **Networking (`mongodb://`)**: Instances listen via TCP (`127.0.0.1` or configured `Bind` address). Outside short-lived setup starts (which listen on a private UNIX socket only, never TCP), UNIX domain sockets stay disabled (`net.unixDomainSocket.enabled: false`) to avoid the Linux `sun_path` 107-byte limit on `/run/db-branch-rt/mongodb/<id>/mongodb-<port>.sock` (where `<id>` can be up to 63 characters, reaching 108+ bytes) and because all MongoDB clients and internal control-plane calls connect via TCP with `?authSource=admin&directConnection=true`.
5. **Same-series upgrades**: `CheckUpgradePath` / `CheckUpgrade` / `StartUpgraded` support minor/patch upgrades within the same series (`7.0.x -> 7.0.y`, `8.0.x -> 8.0.y`, `9.0.x -> 9.0.y`) and reject cross-series jumps or downgrades (such as `8.0.x -> 8.3.y` or `8.0.x -> 9.0.y`) with `FAILED_PRECONDITION`.
6. **Source dump & replace (`base refresh`)**: `DumpSource` validates hosts and rejects system databases (`admin`, `local`, `config`). `Load` drops target databases present in the archive before recreating collections (including capped/options), views, indexes, and documents in batches so refreshes are idempotent. Connects over plaintext TCP without TLS (use only over localhost, VPN, or private networks).

## Usage with `db-branch` (Single-Node & Cluster)

Requires `db-branch` `v0.4.6+` for cluster-wide synchronized module installation (Raft Protocol 35), `FormatDSN` URL wiring (`?authSource=admin&directConnection=true`), and `/run/db-branch-rt` parent directory permissions.

### 1. Install module and MongoDB runtimes across the cluster

Running `module install` on the cluster leader (or any node via API) verifies the Ed25519 signature and archive digests, distributes the module archive to all nodes (including heterogeneous `amd64`/`arm64` clusters), and restarts agents automatically:

```bash
# Install the signed module release across the cluster (when published)
sudo db-branch module install github.com/db-branch/db-branch-rt-mongodb@v<version> \
  --trust-key sha256:<fingerprint>
```

Verify the `sha256:<fingerprint>` value against the [公開鍵の指紋](#公開鍵の指紋) section below before trusting it.

```bash
# Verify every node loaded the exact same module version
db-branch module list

# Install pinned MongoDB Community versions (fetched once by the leader and synced to all nodes)
db-branch runtime install mongodb@8.0.38
db-branch runtime install mongodb@8.0.37
db-branch runtime install mongodb@7.0.48
```

For local development without a signed release manifest, place the module binary and `manifest.json` under `/usr/lib/db-branch/runtimes/mongodb/` on each node and enable `allow_unsigned_runtimes = true` in `/etc/db-branch/config.toml`.

### 2. Create bases, replicate, branch, and connect with `mongosh`

```bash
# Create an empty base (replicated to all cluster nodes by default)
db-branch base create mongo-dev --runtime mongodb@8.0.38

# Configure and run scheduled refresh from an existing MongoDB source
DB_BRANCH_SOURCE_PASSWORD='...' db-branch base refresh set mongo-dev \
  --host 10.0.0.10 --port 27017 --user backup --databases shop --every 24h
db-branch base refresh run mongo-dev

# Control which nodes hold ZFS snapshot replicas of a base
db-branch base replicas mongo-dev all

# Branch from the base (optionally pin to a specific cluster node)
db-branch branch create feat-checkout --base mongo-dev
db-branch branch create feat-worker --base mongo-dev --node node2

# Inspect connection details or print the exact URI (?authSource=admin&directConnection=true)
db-branch connect feat-checkout --reveal
db-branch branch dsn feat-checkout
# Example URI:
#   mongodb://<user>:<password>@<node-host>:<port>/?authSource=admin&directConnection=true
mongosh "$(db-branch branch dsn feat-checkout)"

# Upgrade a branch within the same minor/major series (e.g. 8.0.37 -> 8.0.38)
db-branch branch upgrade feat-legacy --runtime mongodb@8.0.38

# Recreate a lost branch onto another surviving node after failover
db-branch branch recreate feat-worker --node node3
```

## Layout

```
main.go               runtimeplugin.Serve entry point
module.go             pb.RuntimeServer gRPC methods & lifecycle orchestration
config.go             mongod.conf YAML rendering, keyfile/admin secrets, DSN, shutdown & upgrade checks
process.go            os/exec wrapper keeping child stdout/stderr isolated from go-plugin RPC
archive.go            Pure-Go mongodump --archive binary codec with CRC64 verification
client.go             MongoDB control plane & dump/load using mongo-driver/v2
upstream.go           fastdl/full.json verifier with pinned per-series OpenPGP checking
catalog_data.go       PGP + SHA-256 pinned MongoDB Community catalog entries
keys/                 Pinned MongoDB Release Signing PGP public keys (7.0, 8.0/8.3, 9.0)
*_test.go             Unit tests, live feed/PGP tests (-tags live), real mongod tests (-tags integration)
scripts/              mkmanifest.py, sign-manifest.sh, release-asset.sh, conformance.sh
packaging/            nfpm.yaml, postinst
```

## Develop & Test

```bash
make test                                              # go vet + unit tests with coverage
DBB_MONGO_BINARY=/path/to/mongod make integration      # full integration against real mongod (no root)
sudo make conformance MONGO_BINARY=/path/to/mongod     # db-branch-conformance --lifecycle under systemd
go test -tags live -v -run TestLiveMongoDBFeed ./...   # verify catalog digests & PGP .sig against fastdl.mongodb.org
```

Optional environment variables for `make integration`:
- `DBB_MONGO_BINARY_UPGRADE_FROM=/path/to/mongod-8.0.37` — runs real binary `CheckUpgrade` + `StartUpgraded` (`8.0.37 -> 8.0.38`)
- `DBB_MONGO_BINARY_70=/path/to/mongod-7.0.48` — verifies MongoDB 7.0 lifecycle and writes

## 公開鍵の指紋

Release archives bundle `<key_id>.pub` (base64-encoded raw 32-byte Ed25519 public key). Verify its SHA-256 fingerprint before passing `--trust-key`:

| Key ID | SHA-256 Fingerprint |
|---|---|
| `db-branch-rt-2026-1` | `sha256:83fa766fc8df1aab8a4e79f3eb252dbb9820bb67945875f6d74c1a9c33a457cd` |

## Release

### Recommended: Automated GitHub Actions release (tag push)

Pushing a SemVer tag `v<version>` (for example `v0.1.0`) on `main` triggers [`.github/workflows/release.yml`](.github/workflows/release.yml):

```bash
git tag v<version> main
git push origin v<version>
```

1. The `verify` job checks that the tag is a valid `vMAJOR.MINOR.PATCH` SemVer on `origin/main` (matching any pinned version in `Makefile` / `packaging/nfpm.yaml`) and runs `make build`, `make test`, `go vet -tags integration ./...`, and `go vet -tags live ./...`.
2. The `release` job runs in the `release` GitHub environment (restricted to `v*` tags), reads `RUNTIME_SIGNING_KEY`, verifies its derived public key fingerprint against [`packaging/runtime-signing-key.sha256`](packaging/runtime-signing-key.sha256) (`db-branch-rt-2026-1`), runs `make release VERSION=<version> SIGNING_KEY=... SIGNING_KEY_ID=db-branch-rt-2026-1`, removes the temporary key file, and creates the GitHub Release `v<version> (beta)` with the `amd64`/`arm64` `.tar.gz` archives and `SHA256SUMS` (using the matching section from `CHANGELOG.md` if present, or a standard release note).

### Fallback: Local release build (`make release` / `make deb`)

Running `make release` locally is kept as a fallback (for example, offline verification or manual recovery):

```bash
# Build reproducible signed Linux tarballs (amd64 + arm64) and SHA256SUMS
make release VERSION=<semver> SIGNING_KEY=/path/to/key.pem SIGNING_KEY_ID=<key-id>

# Or build a .deb package
make deb SIGNING_KEY=/path/to/key.pem SIGNING_KEY_ID=<key-id> VERSION=<semver> GOARCH=amd64
```

Requires OpenSSL 3+ (on macOS, install via Homebrew rather than LibreSSL) and private keys strictly `0600` stored outside the repository.
