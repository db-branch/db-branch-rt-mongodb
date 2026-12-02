#!/bin/bash
# Runs db-branch-conformance --lifecycle against this module and a real mongod binary.
# usage (root): scripts/conformance.sh <module binary> <mongod binary>
set -eu
mod=$1; mongod=$2
D=/usr/lib/db-branch/runtimes/mongodb
R=/var/lib/db-branch/runtimes/mongodb/0.0
here=$(cd "$(dirname "$0")" && pwd)
created_user=0
cleanup() {
  systemctl stop db-branch-rt@conformance-mongodb.service 2>/dev/null || true
  rm -rf /run/systemd/system/db-branch-rt@conformance-mongodb.service.d /run/db-branch-rt/mongodb \
         /var/lib/db-branch/conformance /var/lib/db-branch/instances/conformance-mongodb /var/lib/db-branch/runtimes/mongodb "$D"
  systemctl daemon-reload
  if [ "$created_user" -eq 1 ]; then
    userdel db-branch-rt-mongodb 2>/dev/null || true
  fi
}
trap cleanup EXIT
if ! id db-branch-rt-mongodb >/dev/null 2>&1; then
  useradd --system --no-create-home --shell /usr/sbin/nologin db-branch-rt-mongodb
  created_user=1
fi
install -d -m 0755 -o root -g root "$D" "$R/bin"
install -m 0755 -o root -g root "$mod" "$D/db-branch-rt-mongodb"
install -m 0755 -o root -g root "$mongod" "$R/bin/mongod"
python3 "$here/mkmanifest.py" "$D"
db-branch-conformance --manifest "$D/manifest.json" --lifecycle
