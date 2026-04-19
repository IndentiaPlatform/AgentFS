#!/usr/bin/env bash
# FUSE latency micro-benchmark for agentfs-mount.
# Populates N files, then times Getattr-heavy workloads.
set -euo pipefail

MOUNT="${1:-/tmp/agentfs-bench}"
N_FILES="${N_FILES:-2000}"
N_DIRS="${N_DIRS:-200}"
REDIS_ADDR="${AGENTFS_REDIS_ADDR:-localhost:6379}"

cleanup() {
  if mount | grep -q " on $MOUNT "; then
    fusermount3 -u "$MOUNT" 2>/dev/null || fusermount -u "$MOUNT" 2>/dev/null || umount "$MOUNT" 2>/dev/null || true
  fi
  rm -rf "$MOUNT"
  redis-cli -h "${REDIS_ADDR%:*}" -p "${REDIS_ADDR##*:}" FLUSHDB >/dev/null 2>&1 || true
}
trap cleanup EXIT

mkdir -p "$MOUNT"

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
fuse:
  attr_timeout_sec: 0
EOF

redis-cli -h "${REDIS_ADDR%:*}" -p "${REDIS_ADDR##*:}" FLUSHDB >/dev/null
./bin/agentfs-admin init --config "$tmpcfg" >/dev/null

./bin/agentfs-mount --config "$tmpcfg" "$MOUNT" >/tmp/mount.log 2>&1 &
MOUNT_PID=$!
sleep 2

echo "=== populating $N_FILES files across $N_DIRS dirs ==="
populate_start=$(date +%s.%N)
for d in $(seq 1 "$N_DIRS"); do
  mkdir -p "$MOUNT/d$d"
done
for i in $(seq 1 "$N_FILES"); do
  d=$((i % N_DIRS + 1))
  echo "content $i $(date +%N)" > "$MOUNT/d$d/f$i.txt"
done
populate_end=$(date +%s.%N)
echo "populate: $(echo "$populate_end - $populate_start" | bc)s"

# Drop kernel + attr caches by remount: pause 5s then re-stat.
sleep 1

run_timed() {
  local label=$1; shift
  # Three runs: cold, warm, warm-warm
  for i in 1 2 3; do
    t=$( { time -p "$@" >/dev/null 2>&1; } 2>&1 | awk '/^real/ {print $2}')
    echo "  [$label] run $i: ${t}s"
  done
}

echo
echo "=== getattr-heavy: find . -type f ==="
run_timed "find" find "$MOUNT" -type f

echo
echo "=== ls -laR (mixed dir + file stat) ==="
run_timed "ls" ls -laR "$MOUNT"

echo
echo "=== stat individual: 500 random files ==="
mapfile -t paths < <(find "$MOUNT" -type f | shuf -n 500)
run_timed "stat500" bash -c 'for p in "$@"; do stat "$p" >/dev/null; done' _ "${paths[@]}"

echo
echo "=== git status on populated dir ==="
(cd "$MOUNT" && git init -q && git -c user.email=t@t -c user.name=t add -A && git -c user.email=t@t -c user.name=t commit -qm initial) || true
run_timed "gitstat" bash -c "cd '$MOUNT' && git status --porcelain"

kill "$MOUNT_PID" 2>/dev/null || true
wait "$MOUNT_PID" 2>/dev/null || true
