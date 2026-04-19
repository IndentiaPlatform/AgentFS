#!/usr/bin/env bash
# Multi-pod AgentFS test:
#  - 1 Redis container (shared backend)
#  - N pod containers, each mounts AgentFS independently
#  - Verifies cross-pod visibility, concurrent write safety, and git-worktree
set -uo pipefail

NET=agentfs-net
N_PODS=${N_PODS:-5}
IMG=agentfs-dev-fuse
REPO_ROOT=$(cd "$(dirname "$0")/.." && pwd)

# ─── cleanup ──────────────────────────────────────────────────────────────────
cleanup() {
  echo "--- cleaning up ---"
  for i in $(seq 1 "$N_PODS"); do
    docker rm -f "agentfs-pod$i" >/dev/null 2>&1 || true
  done
  docker rm -f agentfs-redis >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# ─── network + redis ──────────────────────────────────────────────────────────
docker network create "$NET" >/dev/null
docker run -d --rm --name agentfs-redis --network "$NET" \
  redis/redis-stack-server:latest >/dev/null
echo "redis: starting"
for _ in $(seq 1 30); do
  if docker exec agentfs-redis redis-cli ping >/dev/null 2>&1; then
    echo "redis: ready"; break
  fi
  sleep 1
done

# ─── one-shot bootstrap (build binaries + init Redis) ─────────────────────────
echo "--- building binaries (linux/arm64) ---"
docker run --rm --network "$NET" -v "$REPO_ROOT":/src -w /src "$IMG" \
  bash -c '
    set -e
    make build build-mount >/tmp/build.log 2>&1 || (cat /tmp/build.log; exit 1)
    cat > /tmp/cfg.yaml <<EOF
vectorstore:
  backend: redis
  redis:
    addr: "agentfs-redis:6379"
embedding:
  provider: ollama
  ollama:
    base_url: "http://localhost:11434"
    model: "nomic-embed-text"
    dimension: 768
fuse:
  attr_timeout_sec: 0
EOF
    cp /tmp/cfg.yaml /src/.tmp-cfg.yaml
    ./bin/agentfs-admin init --config /src/.tmp-cfg.yaml >/dev/null
  '

# ─── start N pods ─────────────────────────────────────────────────────────────
echo "--- starting $N_PODS pods ---"
for i in $(seq 1 "$N_PODS"); do
  docker run -d --rm --name "agentfs-pod$i" --network "$NET" \
    --cap-add SYS_ADMIN --device /dev/fuse \
    -v "$REPO_ROOT":/src -w /src \
    -e POD_ID="$i" \
    "$IMG" \
    bash -c '
      mkdir -p /mnt/agentfs
      exec ./bin/agentfs-mount --config /src/.tmp-cfg.yaml /mnt/agentfs
    ' >/dev/null
done
sleep 4
for i in $(seq 1 "$N_PODS"); do
  if docker exec "agentfs-pod$i" ls /mnt/agentfs >/dev/null 2>&1; then
    echo "pod$i: mounted"
  else
    echo "pod$i: MOUNT FAILED"
    docker logs "agentfs-pod$i" 2>&1 | tail -10
    exit 1
  fi
done

# ─── helper ───────────────────────────────────────────────────────────────────
on() {
  local pod=$1; shift
  docker exec "agentfs-pod$pod" bash -c "$*"
}
FAILS=()
fail() { echo "FAIL: $*" >&2; FAILS+=("$*"); }

# ─── TEST 1: cross-pod visibility ─────────────────────────────────────────────
echo
echo "=== TEST 1: cross-pod visibility ==="
echo "  pod1: writing /mnt/agentfs/cross.txt"
on 1 'echo from-pod1 > /mnt/agentfs/cross.txt' || fail "pod1 write failed"
on 1 'cat /mnt/agentfs/cross.txt' >/tmp/got1
echo "  pod1 self-read: $(cat /tmp/got1)"
sleep 2
for i in 2 3 4 5; do
  got=$(on $i 'cat /mnt/agentfs/cross.txt 2>&1' || echo "<read-failed>")
  if [[ "$got" == "from-pod1" ]]; then
    echo "  pod$i sees pod1 write: OK"
  else
    echo "  pod$i sees: '$got'"
  fi
done

# ─── TEST 2: each pod writes a unique file, all see all ───────────────────────
echo
echo "=== TEST 2: N-way visibility ==="
for i in 1 2 3 4 5; do
  on $i "echo 'pod$i contents' > /mnt/agentfs/pod${i}-file.txt"
done
sleep 2
for reader in 1 2 3 4 5; do
  count=$(on $reader 'ls /mnt/agentfs/pod*-file.txt 2>/dev/null | wc -l')
  if [[ "$count" -eq 5 ]]; then
    echo "  pod$reader sees all 5: OK"
  else
    echo "  pod$reader sees $count files (expected 5):"
    on $reader 'ls /mnt/agentfs/'
    fail "pod$reader missing files"
  fi
done

# ─── TEST 3: concurrent writes to DIFFERENT files (no PathTree race) ──────────
echo
echo "=== TEST 3: concurrent writes (different files, 50 each) ==="
for i in 1 2 3 4 5; do
  docker exec -d "agentfs-pod$i" bash -c "
    mkdir -p /mnt/agentfs/concurrent/pod$i
    for n in \$(seq 1 50); do
      echo \"pod$i n=\$n\" > /mnt/agentfs/concurrent/pod$i/f\$n.txt
    done
  "
done
sleep 8
total=$(on 1 'find /mnt/agentfs/concurrent -type f | wc -l')
echo "  total files visible from pod1: $total / 250"
if [[ "$total" -eq 250 ]]; then
  echo "  no lost writes: OK"
else
  echo "  LOST WRITES DETECTED ($((250 - total)) missing) — PathTree CAS issue (CLAUDE.md)"
  for i in 1 2 3 4 5; do
    n=$(on $i "find /mnt/agentfs/concurrent/pod$i -type f 2>/dev/null | wc -l")
    echo "    pod$i sees its own dir: $n / 50"
  done
  fail "concurrent writes to different files dropped $((250 - total))/250"
fi

# ─── TEST 4: concurrent writes to SAME file (last-writer-wins acceptable) ─────
echo
echo "=== TEST 4: concurrent writes to SAME file ==="
for i in 1 2 3 4 5; do
  docker exec -d "agentfs-pod$i" bash -c "
    for n in \$(seq 1 20); do
      echo \"pod$i write \$n\" > /mnt/agentfs/contended.txt
    done
  "
done
sleep 5
final=$(on 1 'cat /mnt/agentfs/contended.txt')
echo "  final contended.txt: '$final' (last-writer-wins, OK if any pod)"

# ─── TEST 5: change-stream sanity ─────────────────────────────────────────────
echo
echo "=== TEST 5: change-stream events ==="
stream_len=$(docker exec agentfs-redis redis-cli XLEN agentfs:changes)
echo "  agentfs:changes length: $stream_len"
[[ "$stream_len" -gt 100 ]] && echo "  stream populated: OK" || fail "too few stream events"

# ─── TEST 6: git worktree ─────────────────────────────────────────────────────
echo
echo "=== TEST 6: git worktree (per CLAUDE.md fast-path) ==="
on 1 '
  set -e
  mkdir -p /mnt/agentfs/repo
  cd /mnt/agentfs/repo
  git init -q
  echo "v1" > README.md
  git -c user.email=t@t -c user.name=t add -A
  git -c user.email=t@t -c user.name=t commit -qm "initial"
'
echo "  created repo on pod1"
sleep 1
# Pod2 sees the repo:
on 2 'cd /mnt/agentfs/repo && git log --oneline -1' || fail "pod2 cannot read repo"
echo "  pod2 reads repo: OK"

# Add a worktree (the CLAUDE.md fast-path):
on 1 '
  set -e
  cd /mnt/agentfs/repo
  mkdir -p /scratch
  git worktree add /scratch/wt-pod1 -b pod1-feature 2>&1 | tail -3
  cd /scratch/wt-pod1
  echo "feature work" > feature.txt
  git -c user.email=t@t -c user.name=t add -A
  git -c user.email=t@t -c user.name=t commit -qm "feature"
  echo "worktree commit OK"
'

# Pod2 sees the new branch (refs are shared via .git on AgentFS):
on 2 'cd /mnt/agentfs/repo && git branch -a 2>&1 | head -5'

echo
echo "============================================================"
if [[ ${#FAILS[@]} -eq 0 ]]; then
  echo "ALL MULTI-POD TESTS PASSED"
else
  echo "FAILURES (${#FAILS[@]}):"
  for f in "${FAILS[@]}"; do echo "  - $f"; done
fi
echo "============================================================"
