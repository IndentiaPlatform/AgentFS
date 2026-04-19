#!/usr/bin/env bash
# FUSE smoke test for agentfs-mount.
#
# Prerequisites:
#   - macFUSE or FUSE-T installed (macOS) / fuse3 (Linux)
#   - Redis Stack running locally on localhost:6379 (or AGENTFS_REDIS_ADDR set)
#   - bin/agentfs-mount built with: make build-mount
#
# Usage: ./scripts/fuse-smoke.sh [mountpoint]

set -euo pipefail

MOUNT="${1:-/tmp/agentfs-smoke}"
REDIS_ADDR="${AGENTFS_REDIS_ADDR:-localhost:6379}"

cleanup() {
  if mount | grep -q " on $MOUNT "; then
    fusermount3 -u "$MOUNT" 2>/dev/null || fusermount -u "$MOUNT" 2>/dev/null || umount "$MOUNT" 2>/dev/null || true
  fi
  rm -rf "$MOUNT"
}
trap cleanup EXIT

mkdir -p "$MOUNT"

# --- Prep config ---
tmpcfg=$(mktemp)
cat >"$tmpcfg" <<EOF
vectorstore:
  backend: redis
  redis:
    addr: "$REDIS_ADDR"
embedding:
  provider: ollama
  ollama:
    base_url: "http://localhost:11434"
    model: "nomic-embed-text"
    dimension: 768
indexer:
  cortex_url: "http://localhost:7337"
  space_id: "agentfs-smoke"
EOF

# --- Bootstrap empty PathTree ---
echo ">> bootstrap empty PathTree in Redis"
./bin/agentfs-admin init --config "$tmpcfg" || true

# --- Mount in background ---
echo ">> mounting at $MOUNT"
./bin/agentfs-mount --config "$tmpcfg" "$MOUNT" &
MOUNT_PID=$!
sleep 2

fail() { echo "FAIL: $*" >&2; kill "$MOUNT_PID" 2>/dev/null || true; exit 1; }

# --- Band A: basic read/write ---
echo ">> test: write + cat"
echo "hello world" > "$MOUNT/a.txt"
[[ "$(cat "$MOUNT/a.txt")" == "hello world" ]] || fail "cat mismatch"

echo ">> test: mkdir + nested write"
mkdir -p "$MOUNT/src"
echo "package main" > "$MOUNT/src/main.go"
[[ "$(cat "$MOUNT/src/main.go")" == "package main" ]] || fail "nested cat mismatch"

echo ">> test: ls"
ls -la "$MOUNT" >/dev/null || fail "ls failed"

echo ">> test: grep -r"
grep -r "hello" "$MOUNT" >/dev/null || fail "grep failed"

echo ">> test: rename (editor pattern)"
echo "new content" > "$MOUNT/.a.txt.swp"
mv "$MOUNT/.a.txt.swp" "$MOUNT/a.txt"
[[ "$(cat "$MOUNT/a.txt")" == "new content" ]] || fail "rename pattern failed"

echo ">> test: rm"
rm "$MOUNT/a.txt"
[[ ! -f "$MOUNT/a.txt" ]] || fail "rm didn't remove"

echo ">> test: git init + commit"
mkdir -p "$MOUNT/repo"
(cd "$MOUNT/repo" && git init -q && echo "readme" > README.md && git add README.md && git -c user.email=t@t -c user.name=t commit -qm initial) || fail "git flow failed"

echo ">> test: chmod +x"
echo '#!/bin/sh' > "$MOUNT/run.sh"
chmod +x "$MOUNT/run.sh"
[[ -x "$MOUNT/run.sh" ]] || fail "chmod +x not honored"

echo ">> test: symlink"
ln -s "/etc/hosts" "$MOUNT/link"
[[ "$(readlink "$MOUNT/link")" == "/etc/hosts" ]] || fail "symlink target mismatch"

echo ">> test: change-stream pub"
STREAM_LEN=$(redis-cli -h "${REDIS_ADDR%:*}" -p "${REDIS_ADDR##*:}" XLEN agentfs:changes)
[[ "$STREAM_LEN" -gt 0 ]] || fail "no change events in agentfs:changes"

echo ""
echo "ALL SMOKE TESTS PASS"

kill "$MOUNT_PID" 2>/dev/null || true
wait "$MOUNT_PID" 2>/dev/null || true
