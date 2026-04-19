#!/usr/bin/env bash
# Multi-pod FUSE latency benchmark.
#
# Setup: N pods, one Redis. Pod1 populates the corpus; cross-pod sync
# propagates it. Then all N pods concurrently run getattr-heavy workloads
# and we report per-pod wall-clock + min/median/max across pods.
set -uo pipefail

NET=agentfs-bench-net
N_PODS=${N_PODS:-5}
N_FILES=${N_FILES:-2000}
N_DIRS=${N_DIRS:-200}
IMG=agentfs-dev-fuse
REPO_ROOT=$(cd "$(dirname "$0")/.." && pwd)

cleanup() {
  echo "--- cleanup ---"
  for i in $(seq 1 "$N_PODS"); do
    docker rm -f "agentfs-bp$i" >/dev/null 2>&1 || true
  done
  docker rm -f agentfs-bench-redis >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# ─── infra ────────────────────────────────────────────────────────────────────
docker network create "$NET" >/dev/null
docker run -d --rm --name agentfs-bench-redis --network "$NET" \
  redis/redis-stack-server:latest >/dev/null
echo "redis: starting"
for _ in $(seq 1 30); do
  docker exec agentfs-bench-redis redis-cli ping >/dev/null 2>&1 && { echo "redis: ready"; break; }
  sleep 1
done

# ─── build + bootstrap ────────────────────────────────────────────────────────
echo "--- build binaries (linux/arm64) ---"
docker run --rm --network "$NET" -v "$REPO_ROOT":/src -w /src "$IMG" \
  bash -c '
    set -e
    make build build-mount >/tmp/build.log 2>&1 || (cat /tmp/build.log; exit 1)
    cat > /src/.bench-cfg.yaml <<EOF
vectorstore:
  backend: redis
  redis:
    addr: "agentfs-bench-redis:6379"
embedding:
  provider: ollama
  ollama:
    base_url: "http://localhost:11434"
    model: "nomic-embed-text"
    dimension: 768
fuse:
  attr_timeout_sec: 0
EOF
    ./bin/agentfs-admin init --config /src/.bench-cfg.yaml >/dev/null
  '

# ─── start pods ───────────────────────────────────────────────────────────────
echo "--- start $N_PODS pods ---"
for i in $(seq 1 "$N_PODS"); do
  docker run -d --rm --name "agentfs-bp$i" --network "$NET" \
    --cap-add SYS_ADMIN --device /dev/fuse \
    -v "$REPO_ROOT":/src -w /src \
    "$IMG" \
    bash -c '
      mkdir -p /mnt/agentfs
      exec ./bin/agentfs-mount --config /src/.bench-cfg.yaml /mnt/agentfs
    ' >/dev/null
done
sleep 4
for i in $(seq 1 "$N_PODS"); do
  docker exec "agentfs-bp$i" ls /mnt/agentfs >/dev/null 2>&1 && echo "  pod$i mounted" || { echo "  pod$i FAILED"; docker logs "agentfs-bp$i" | tail -5; exit 1; }
done

on() { local pod=$1; shift; docker exec "agentfs-bp$pod" bash -c "$*"; }

# ─── populate from pod1 ───────────────────────────────────────────────────────
echo
echo "=== populate $N_FILES files / $N_DIRS dirs from pod1 ==="
populate_t=$(on 1 "
  start=\$(date +%s.%N)
  for d in \$(seq 1 $N_DIRS); do mkdir -p /mnt/agentfs/d\$d; done
  for i in \$(seq 1 $N_FILES); do
    d=\$((i % $N_DIRS + 1))
    echo \"content \$i \$(date +%N)\" > /mnt/agentfs/d\$d/f\$i.txt
  done
  end=\$(date +%s.%N)
  awk -v s=\$start -v e=\$end 'BEGIN{printf \"%.2f\", e-s}'
")
echo "  populate: ${populate_t}s on pod1"

# ─── wait for cross-pod sync ──────────────────────────────────────────────────
echo "  waiting for cross-pod sync to settle..."
for try in $(seq 1 30); do
  ok=true
  for i in $(seq 2 "$N_PODS"); do
    cnt=$(on $i "find /mnt/agentfs -maxdepth 2 -type f 2>/dev/null | wc -l" || echo 0)
    if [[ "$cnt" -lt $((N_FILES - 5)) ]]; then ok=false; break; fi
  done
  $ok && { echo "  synced after ${try}s"; break; }
  sleep 1
done

# ─── concurrent workloads ─────────────────────────────────────────────────────
mkdir -p /tmp/agentfs-bench-results
rm -f /tmp/agentfs-bench-results/*

run_concurrent() {
  local label=$1; shift
  local cmd=$*
  local pids=()
  for i in $(seq 1 "$N_PODS"); do
    docker exec "agentfs-bp$i" bash -c "
      t=\$( { time -p $cmd >/dev/null 2>&1; } 2>&1 | awk '/^real/ {print \$2}')
      echo \$t
    " > "/tmp/agentfs-bench-results/${label}_pod${i}.t" &
    pids+=($!)
  done
  for p in "${pids[@]}"; do wait $p; done
}

summarise() {
  local label=$1
  local times=()
  for i in $(seq 1 "$N_PODS"); do
    t=$(<"/tmp/agentfs-bench-results/${label}_pod${i}.t")
    times+=("$t")
  done
  local sorted
  sorted=$(printf '%s\n' "${times[@]}" | sort -n)
  local min p50 max
  min=$(echo "$sorted" | head -1)
  max=$(echo "$sorted" | tail -1)
  p50=$(echo "$sorted" | awk -v n=${#times[@]} 'NR==int((n+1)/2)')
  printf "  [%-10s] pods: %s  | min=%ss p50=%ss max=%ss\n" "$label" "${times[*]}" "$min" "$p50" "$max"
}

echo
echo "=== concurrent workloads on all $N_PODS pods (each pod runs the cmd once, in parallel with the others) ==="

echo
echo "-- find . -type f --"
run_concurrent find "find /mnt/agentfs -type f"
summarise find

echo
echo "-- ls -laR --"
run_concurrent ls "ls -laR /mnt/agentfs"
summarise ls

echo
echo "-- stat 500 random files --"
on 1 'find /mnt/agentfs -type f | shuf -n 500 > /tmp/paths.txt'
sleep 1
for i in $(seq 1 "$N_PODS"); do
  docker cp agentfs-bp1:/tmp/paths.txt /tmp/paths.txt 2>/dev/null
  docker cp /tmp/paths.txt "agentfs-bp$i:/tmp/paths.txt" 2>/dev/null
done
run_concurrent stat500 'while read p; do stat "$p" >/dev/null; done </tmp/paths.txt'
summarise stat500

echo
echo "-- git status (one repo committed first by pod1, all 5 stat it) --"
on 1 '
  set -e
  cd /mnt/agentfs
  git init -q
  git -c user.email=t@t -c user.name=t add -A 2>/dev/null
  git -c user.email=t@t -c user.name=t commit -qm initial 2>/dev/null
' >/dev/null
sleep 2
run_concurrent gitstat 'cd /mnt/agentfs && git status --porcelain'
summarise gitstat

echo
echo "============================================================"
echo "DONE — N_PODS=$N_PODS  N_FILES=$N_FILES  N_DIRS=$N_DIRS"
echo "============================================================"
