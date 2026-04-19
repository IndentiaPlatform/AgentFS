<div align="center">

# IndentiaAgentFS

**A POSIX filesystem for AI coding agents, backed by Redis and indexed into Cortex.**

</div>

---

IndentiaAgentFS gives AI coding agents a real filesystem mount (`/mnt/agentfs`) with
sub-millisecond reads/writes, while asynchronously streaming every change into
[Cortex](https://gitlab.lvm.local/indentia/cortex) for deep semantic + graph search.

The agent uses ordinary tools — `cat`, `grep`, `rg`, `find`, `git`, its own
Edit/Write tools — and simultaneously gets MCP-level queries like
`search_codebase`, `get_dependency_path`, `get_why` on the same corpus.

**Three access paths, three latency budgets, zero overlap:**

```
 hot:  /mnt/agentfs/<path>        Redis (bytes)          sub-ms
 warm: /mnt/agentfs/.trigrep/<q>/ trigrep (regex/literal) ~3 ms
 cold: MCP search_codebase        Cortex (graph/wiki)    2–8 s
```

With the `agentfs-grep` wrapper installed, plain `grep -r` on the mount runs
**faster than native ext4 grep** (16 ms vs 20 ms on a 33 MB / 2771-file repo)
by pre-filtering through the trigram index. See [Agent hot path](#agent-hot-path).

```
┌────────── agent pod ──────────┐        ┌──────────── cortex ────────────┐
│  Claude Code / Cursor / …     │        │  /api/ingest/corpus/text       │
│          │ POSIX              │        │  MCP: search_codebase,         │
│          ▼                    │        │       get_dependency_path, …   │
│   /mnt/agentfs  (FUSE)        │        └────────────┬───────────────────┘
│          │                    │                     │
│          ▼                    │                     │
│   agentfs-mount  (cgofuse)    │                     │
│          │ Go calls           │                     │
│          ▼                    │                     │
│   pkg/vfs.VirtualFS           │                     │
│          │                    │                     │
│          ▼                    │        ┌─── agentfs-indexer ─────┐
│   Redis Stack  ◄──────────────┼────────┤  XREADGROUP consumer-   │
│   • file:<slug>  hash         │        │  group, debounce 2s,    │
│   • chunk:<slug>:<i> hash     │        │  POST to Cortex         │
│   • HNSW vector index         │        └─────────────────────────┘
│   • changes  Redis Stream     │
└───────────────────────────────┘
```

## Why

A coding agent wants two things at once:

1. **A fast, familiar filesystem** — so it can `grep`, stream files, and run
   `git`, `go build`, `npm install` exactly the way a human would. Micro-VM
   sandboxes take ~45s to boot and cost real money per session.
2. **A deep semantic index** — so it can ask "why does this module exist?",
   "what depends on X?", "where is dead code?". That needs LLM-expensive
   indexing that can't be on the hot path.

IndentiaAgentFS splits the two:

- **Hot path**: Redis Stack. `ls` and `stat` are in-memory; `cat` is one
  `HGETALL`; writes are one `MULTI`/`EXEC` round-trip. Sub-ms at agent scale.
- **Cold path**: an async indexer consumes the Redis change-stream, debounces
  rapid writes, and pushes to Cortex where the LLM-heavy work happens.

The agent never waits for indexing. Cortex is eventually consistent (~1–3s).

## Quick start (local)

```bash
# 1. Hot store
brew install redis     # or: docker run --rm -d -p 6379:6379 redis/redis-stack-server:latest
redis-server --daemonize yes

# 2. FUSE userspace (macOS)
brew tap macos-fuse-t/cask && brew install --cask fuse-t
# Linux: apt install fuse3 libfuse3-dev

# 3. Build
make build          # agentfs, agentfs-admin, agentfs-indexer
make build-mount    # agentfs-mount  (needs FUSE headers, uses -tags=fuse)

# 4. Config (BWS refs optional)
cp config.example.yaml ~/.agentfs/config.yaml

# 5. Bootstrap the empty PathTree in Redis
./bin/agentfs-admin init

# 6. Mount
./bin/agentfs-mount /mnt/agentfs &

# 7. (optional) Start the async Cortex indexer
./bin/agentfs-indexer &

# 8. Use it like any filesystem
echo "hello" > /mnt/agentfs/a.md
cat /mnt/agentfs/a.md
grep -r hello /mnt/agentfs
```

## Data model

| Redis key                     | Type    | Purpose                                           |
|-------------------------------|---------|---------------------------------------------------|
| `agentfs:tree`                | Hash    | one field per path → JSON `VirtualNode`; reserved field `:meta:` holds version + metadata. Atomic per-node mutations (`HSET`/`HDEL`) — no full-tree CAS needed. Legacy gzipped-JSON String format auto-migrated on first read. |
| `agentfs:file:<slug>`         | Hash    | type/mode/size/mtime + byte-exact content blob    |
| `agentfs:chunk:<slug>:<idx>`  | Hash    | text + float32 embedding blob + metadata          |
| `agentfs:chunks:<slug>`       | Set     | index of chunk-IDs per file                       |
| `agentfs:lazy:<slug>`         | Hash    | external S3 pointer for large files               |
| `agentfs:lock:<key>`          | String  | advisory lock (SETNX EX, Lua CAS release)         |
| `agentfs:changes`             | Stream  | bounded change-stream for async indexing          |
| `agentfs:idx:chunks`          | FT idx  | RediSearch: TEXT `text` + HNSW COSINE `embedding` |

The **FileRecord blob is the byte-exact source of truth** for reads. Chunks are
a secondary index for full-text + vector search only. (Regression caught by
`TestVirtualFS_ByteExactReadback_TrailingNewline`: early versions read through
the chunker and lost trailing `\n`, which NFS padded with `\x00`, breaking
`git commit`.)

## Agent hot path

The filesystem alone is just storage. These three surfaces are what an agent
actually uses day-to-day:

### 1. `/.trigrep/<query>/` — virtual search tree

On any AgentFS mount with `trigrep.enabled: true`, the reserved path
`/mnt/agentfs/.trigrep/` is a synthetic directory served by the mount itself.
Listing a subdir runs a trigram-index lookup; the entries are the files
whose content contains the query. Reading an entry returns `grep -n` style
output for that file.

```bash
# list files containing the literal "handleLogin"
ls /mnt/agentfs/.trigrep/handleLogin/

# grep-n style match view
cat /mnt/agentfs/.trigrep/handleLogin/src/auth/login.tsx
# → src/auth/login.tsx:42:  handleLogin(user)

# regex (prefix "re:")
ls /mnt/agentfs/.trigrep/re:use[A-Z][a-zA-Z]+/
```

Grammar: `lit:<s>` (explicit literal), `re:<regex>`, default = literal.
Results cached for 5 s; the cache is flushed on every rebuild.

### 2. `agentfs-find` — drop-in `find` wrapper

Same idea, different command. `find` on a FUSE mount costs one `stat()` per
entry — 500+ ms on a mid-sized repo because every call round-trips through
our userspace handler. The wrapper redirects the query to the ext4 mirror
and rewrites output paths back to the mount view. All `find` predicates
work (-name, -type, -size, -mtime, -exec, -print0, …) because we never
parse them; they're forwarded verbatim.

```bash
ln -sf /usr/local/bin/agentfs-find /usr/local/bin/find
# AGENTFS_GREP_MOUNTS is shared with the grep wrapper.
```

Bench on docker.lvm.local, 33 MB / 2771 files:

| Command                              | Time     | vs native |
|--------------------------------------|----------|-----------|
| `find /tmp/native-bo -type f -name '*.ts'` | 20.8 ms | 1.00× |
| `agentfs-find … -type f -name '*.ts'`      | **26.0 ms** | **1.31×** |
| `find … -type f` (all files)               | 19.9 ms | 1.00× |
| `agentfs-find … -type f`                   | **25.1 ms** | **1.26×** |
| Plain `find` through FUSE (any query)      | 508–724 ms | 25–36× |

`find` is now within 1.3× of native and ~25× faster than plain FUSE find.
The remaining ~5 ms overhead is subprocess spawn + path-rewrite; close
to the floor of what a wrapper can do.

### 3. `agentfs-grep` — drop-in `grep` wrapper

Ship `/usr/local/bin/agentfs-grep` and symlink `/usr/local/bin/grep` to it.
The wrapper is CLI-compatible with common `grep` flags (`-r`, `-i`, `-w`,
`-F`, `-l`, `-n`, `-E`, `-A/-B/-C`, `--include`, `--exclude`) and accelerates
invocations whose target is under a known AgentFS mount. Anything it can't
accelerate (`-v`, paths outside the mount, unparseable flags) is forwarded
untouched to `/bin/grep`.

```bash
ln -sf /usr/local/bin/agentfs-grep /usr/local/bin/grep

export AGENTFS_GREP_MOUNTS=/mnt/agentfs=/var/cache/agentfs/trigrep-src
export AGENTFS_TRIGREP_BIN=/usr/local/bin/trigrep
export AGENTFS_GREP_FAST=1   # skip the ext4 verify pass; trust trigram candidates
```

Bench on docker.lvm.local, 33 MB / 2771 files:

| Command                          | Time    | vs native `rg` |
|----------------------------------|---------|----------------|
| `rg -l useState` (ext4)          | 14.3 ms | 1.00×          |
| `grep -rl useState` (ext4)       | 19.8 ms | 1.39×          |
| `agentfs-grep` verified (-l)     | 23.4 ms | 1.64×          |
| **`agentfs-grep` FAST (-l)**     | **16.2 ms** | **1.13× — faster than native grep** |
| Plain `grep -r` through FUSE     | 537.7 ms | 37.6×         |

The FAST path answers entirely from the Go-native trigrep reader
(`pkg/trigrep/reader.go`, mmap-compatible, zero subprocess) with ~18 %
false-positive files due to trigram collisions. The verified path re-opens
each candidate on ext4 to eliminate false positives — still 1/30th the
cost of plain grep over FUSE.

### 3. `agentfs_regex_search` — MCP tool

`cmd/agentfs-mcp` runs a stdio MCP server in a pod that shares the Redis
change-stream. It exposes one tool:

```
agentfs_regex_search
  pattern  required — literal; prefix `re:` for regex, `lit:` for explicit literal
  path     optional — narrow to a sub-tree
  limit    optional — default 50
  mode     optional — "matches" (default) or "files"
```

Output: NDJSON `{file, line, content}` per match. The MCP pod shares the
same scratch mirror + trigrep index as the mount pod.

## Trigrep indexer

A goroutine inside `agentfs-mount` (or a standalone process in an MCP-only
pod) watches `agentfs:changes` with its own Redis consumer group. For each
event it materialises the current file content from Redis into a scratch
directory (default `<cache>/trigrep-src/`), then debounces and rebuilds the
trigram index via `trigrep index <scratch>`.

```yaml
trigrep:
  enabled: true
  binary: /usr/local/bin/trigrep   # falls back to PATH lookup
  source_dir: ""                   # default: fuse.cache_dir + /trigrep-src
  debounce_wait_ms: 5000
  debounce_max_events: 500
```

Defaults are tuned for agent write patterns: a burst of edits (500 events)
triggers an immediate rebuild; idle periods wait 5 s. First-boot cold start
walks the PathTree and materialises everything in one pass.

The trigrep binary itself is upstream at <https://github.com/ZeroZ-lab/trigrep>
(or equivalent). On Debian 12 target hosts whose cargo is too old, cross-build
from macOS:

```bash
brew tap messense/macos-cross-toolchains
brew install x86_64-unknown-linux-musl
rustup target add x86_64-unknown-linux-musl
cargo build --release --target x86_64-unknown-linux-musl
scp target/x86_64-unknown-linux-musl/release/trigrep root@host:/usr/local/bin/
```

## POSIX coverage

| Band | Op class                                                | Status |
|------|---------------------------------------------------------|--------|
| A    | stat, readdir, open/read/release, create/write/truncate/flush/release, unlink, mkdir, rmdir, rename, chmod, utimens, statfs, fsync, access | ✅ |
| B    | symlink/readlink, xattr (list/get/set/remove), O_EXCL via Create, advisory flock via AcquireLock/ReleaseLock | ✅ |
| C    | hardlink, mknod, chown, ioctl                           | ENOSYS (by design) |

Live-verified on FUSE-T: `echo`, `cat`, `mv` (editor save-pattern), `rm`,
`chmod +x`, `ln -s`, `grep -r`, `mkdir`, and `git init/add/commit` against
a repo inside the mount.

## Storage backends

The write path assumes **Redis Stack** (requires RediSearch + vector module).
The read-only adapters from the upstream project still work for batch-ingest
workflows:

| Backend      | Read | Write | Search        | Config `backend:` |
|--------------|:----:|:-----:|---------------|-------------------|
| Redis Stack  |  ✅  |  ✅   | HNSW + TEXT   | `redis`           |
| SQLite       |  ✅  |       | brute-force   | `sqlite`          |
| Zilliz REST  |  ✅  |       | HNSW          | `zilliz`          |
| Milvus gRPC  |  ✅  |       | HNSW          | `milvus`          |

Only `redis` implements the `MutableStore` interface required by FUSE writes.

## Cortex integration

`agentfs-indexer` is a stateless consumer of `agentfs:changes` using a Redis
consumer-group (`agentfs-cortex-indexer`). It:

1. Reads up to 64 events at a time via `XREADGROUP BLOCK 5s`.
2. Debounces per slug for `indexer.debounce_ms` (default 2s) — rapid saves
   coalesce into one Cortex push.
3. `POST /api/ingest/corpus/text` with the reassembled content and tags
   `["agentfs", "<op>"]`.
4. `XACK` on 2xx; retains pending on 5xx/network (retried on next loop).
5. Skips empty files, dir-only events, and deletes.

Scale by running more replicas in the same consumer-group — Redis load-balances
events. Each agent-pod is stateless; the only durable state is Redis.

## Why mount instead of clone

The biggest practical win for agent deployments is *not* the steady-state
read/write latency — it's eliminating the cold-start cost of getting a
working tree onto a fresh pod.

A typical agent-pod cold start without AgentFS:

```
git clone <repo>          10–60 s   (depends on size + network)
npm/go/cargo install      30–300 s  (model is idle, paying for nothing)
warm caches               5–30 s
```

With AgentFS the same pod just mounts:

```
agentfs-mount /mnt/agentfs   ~3 s    (FUSE handshake + first PathTree HGETALL)
work begins                  immediately on shared, already-populated tree
```

Secondary wins that fall out of the same architecture:

- **No tree divergence.** Pod A and Pod B see the same working tree without a
  push/pull dance — cross-pod sync propagates within ~50 ms (debounced).
- **No disk-quota bloat.** 100 agent pods sharing one 10 GB workspace beats
  100 × 10 GB clones on 100 emptyDirs.
- **Janitor does `git fetch` once.** All pods see the new refs via cross-pod
  sync — no N× upstream pulls.
- **Restart-tolerant context.** Pod-restart loses no working state; everything
  is in Redis.
- **Worktree split for builds.** Keep `.git` on the mount (refs/objects shared)
  but put the working tree on emptyDir/ext4 so `go build`, `npm install`,
  `cargo` write build artifacts to node-local disk.

### `git worktree add` cost (1000 files / 1102 objects, 5-pod test)

| Scenario | trial 1 | trial 2 | trial 3 | vs ext4 |
|---|---|---|---|---|
| `.git` on AgentFS, working tree on `/scratch` (ext4) — recommended fast-path | 2.83 s | 4.11 s | 12.62 s | ~270× |
| Both `.git` and working tree on AgentFS | 22.40 s | 19.58 s | 23.83 s | ~900× |
| Baseline: everything on ext4 | 0.03 s | 0.02 s | 0.02 s | 1× |

Recommendation for agent pods: always use the split layout. The ~6 s
worktree creation happens once per pod and is followed by minutes-to-hours
of actual work — the cost is negligible compared to a fresh clone.

### 5-pod concurrency overhead (2000 files / 200 dirs, optimised build)

All five pods run the same workload concurrently against the shared mount.
Per-pod wall-clock + min/p50/max across pods, vs the same workload on a
single pod:

| Workload | per-pod (5 concurrent) | min | p50 | max | vs single-pod |
|---|---|---|---|---|---|
| `find -type f` | 0.06 / 0.05 / 0.06 / 0.06 / 0.06 | 0.05 | 0.06 | 0.06 | ~2× (was 0.03 s) |
| `ls -laR` (cold) | 1.05 / 1.41 / 0.93 / 0.83 / 0.92 | 0.83 | 0.93 | 1.41 | iso (was 1.06 s) |
| `stat 500 files` | 0.36 / 0.37 / 0.36 / 0.37 / 0.37 | 0.36 | 0.37 | 0.37 | ~2× (was 0.19 s) |
| Cross-pod sync settle (2000 new files) | — | — | 2 s | — | — |

Per-pod times are tightly clustered (`stat500` spread is 0.36–0.37 s), so
the system scales without one pod starving another. The ~2× overhead on
`find` and `stat500` is shared Redis contention, not lock contention in our
layer.

Reproducible via:

```bash
bash scripts/multipod-latency-bench.sh   # latency under 5-pod concurrency
bash scripts/multipod-test.sh            # cross-pod visibility + concurrency regression
```

## Multi-pod operation

AgentFS is built so N agent pods can share one Redis-backed workspace and see
each other's writes within ~50 ms.

### Cross-pod sync

Each `agentfs-mount` process runs a goroutine that tails `agentfs:changes`
with its own consumer group (`agentfs-mount-<originID>`, created at the stream
tip so historic events aren't replayed). When a remote pod publishes a write,
the watcher reloads the PathTree from Redis (`HGETALL agentfs:tree`) under the
mount's index lock and invalidates the affected entries in the FUSE attr +
dentry caches. Self-writes are skipped via the `Origin` field on every
`ChangeEvent` — the publishing pod stamps a per-process random ID
(`hostname-pid-rand`) and the watcher drops events whose `Origin` matches its
own.

Reload + invalidation are debounced over 50 ms so a burst of remote writes
collapses into one `HGETALL`. Tree reload acquires the index write-lock
*after* the network read completes, so concurrent local reads only block
during the in-memory swap.

```
pod-A: write /a.txt → HSET tree /a.txt … → XADD changes {origin:A, slug:/a.txt}
pod-B: XREADGROUP …                       → reload tree (HGETALL)
                                          → InvalidateRemote("/a.txt", parent)
                                          → next stat() on pod-B sees /a.txt
```

End-to-end visibility verified by [`scripts/multipod-test.sh`](./scripts/multipod-test.sh)
(5 pods × 1 mount, shared Redis): cross-pod reads, N-way visibility,
concurrent writes to disjoint paths (250/250 land), and `git worktree`
branches all propagate.

### Atomic PathTree mutations

The legacy "load whole tree → modify → write whole tree" pattern was
last-writer-wins under concurrent multi-pod writes (5 pods × 50 files →
~50/250 survived). Today every mutation is a single atomic Redis op:

| Mount op  | Redis call(s)                      |
|-----------|------------------------------------|
| `Put`     | `HSET agentfs:tree <path> …` (+ new parent dirs in one `TxPipeline`) |
| `Mkdir`   | `HSET agentfs:tree <path> …` (+ parents)                              |
| `Delete`  | `HDEL agentfs:tree <path>`                                            |
| `Rename`  | `TxPipeline HDEL old + HSET new` for each affected descendant         |
| `Symlink` | `HSET agentfs:tree <link> …`                                          |

No CAS / WATCH / Lua needed — Redis hash field operations are already atomic.
`UpsertPathTree` (full replace) is now used only by `agentfs-admin init` and
the legacy-format migration.

### Git caveats

The two remaining git-specific gotchas under multi-pod operation:

- **Serialise `git gc`**. Don't let multiple pods run `git gc` on the same
  mount: gc rewrites `.git/objects/pack/` and concurrent gc across pods can
  leave one pod reading half-rewritten packs. Mitigations:
  - set `gc.auto=0` globally and let the [janitor](./cmd/agentfs-janitor)
    perform gc on a schedule (single leader via Redis lock), or
  - pin gc to one pod only and disable on the others.
- **`.git` on the mount, working tree on emptyDir** — fast-path for build-
  heavy workloads. Git worktrees support this split natively:
  `.git/worktrees/<pod>/gitdir` points at the pod's working copy, and the
  pod-local `.git` is a tiny file (not a dir) pointing back. This keeps
  object database + refs shared via AgentFS while `go build`, `npm install`,
  `cargo` etc. hit node-local ext4 for their intermediate files.
  ```bash
  # on the mount (shared)
  git -C /mnt/agentfs/repo worktree add /scratch/pod-$POD_ID -b agent/$POD_ID
  # inside the pod
  cd /scratch/pod-$POD_ID && go build ./...
  # commit lands in the shared object db on AgentFS
  ```

## Kubernetes

Reference manifests in [`deploy/k8s/`](./deploy/k8s/):

- `redis-stack.yaml` — StatefulSet + headless Service, 50Gi PVC.
- `agentfs-indexer.yaml` — Deployment (2+ replicas), ConfigMap, Secret.
- `agent-pod-sample.yaml` — agent container + `agentfs-mount` sidecar with
  `SYS_ADMIN`, `/dev/fuse` hostPath, and `mountPropagation: Bidirectional`.

Build + push the image first:

```bash
buildah bud --target runtime -t quay.lvm.local/lvmit/agentfs:latest .
buildah bud --target mount   -t quay.lvm.local/lvmit/agentfs-mount:latest .
```

## Development

```bash
make test                      # unit tests for pkg/... + internal/...
make test-redis                # miniredis-backed adapter tests only
make test-integration-redis    # real Redis Stack (needs :6389)
make fuse-test-docker          # build + smoke the FUSE mount in Linux container
bash scripts/multipod-test.sh  # 5-pod cross-visibility + concurrency regression test
```

Latency micro-benchmarks for the regex-cache, mkdir-dedupe, and ChangeEvent
allocator-pool tweaks live in `pkg/vfs/regex_cache_bench_test.go` and
`pkg/trigrep/optimisations_bench_test.go`:

```bash
go test -bench=. -benchmem -run=^$ ./pkg/vfs/... ./pkg/trigrep/...
```

End-to-end FUSE latency (Getattr-heavy workloads on a populated mount) is
exercised by [`scripts/fuse-latency-bench.sh`](./scripts/fuse-latency-bench.sh)
inside the dev-fuse container.

```
agentfs/
├── cmd/
│   ├── agentfs/            # CLI: ls/cat/grep/find/search/ingest
│   ├── agentfs-admin/      # init / bootstrap PathTree
│   ├── agentfs-mount/      # FUSE mount (build with -tags=fuse)
│   ├── agentfs-indexer/    # Cortex push consumer
│   ├── agentfs-janitor/    # periodic git fetch/merge/push coordinator
│   ├── agentfs-mcp/        # MCP stdio server exposing agentfs_regex_search
│   ├── agentfs-grep/       # drop-in grep wrapper (trigrep-accelerated)
│   └── agentfs-find/       # drop-in find wrapper (redirect to ext4 mirror)
├── pkg/
│   ├── vfs/                # VirtualFS + writable API + chunker
│   ├── vectorstore/        # Redis adapter (+ SQLite, Zilliz REST/gRPC)
│   ├── fuse/               # cgofuse bindings for Band A + B ops + cache layers
│   ├── indexer/            # change-stream → Cortex pusher
│   ├── trigrep/            # materializer + pure-Go trigrep index reader
│   ├── janitor/            # Redis-leader coordinator for git ops
│   ├── mcp/                # agentfs_regex_search tool
│   └── embedding/          # OpenAI, Cohere, SiliconFlow, Ollama providers
├── deploy/k8s/             # StatefulSet + Deployment + agent-pod sample
├── scripts/                # fuse-smoke.sh, dev-fuse.Dockerfile
└── Containerfile           # multi-stage: runtime + mount variants
```

## Origin

Fork of [ZeroZ-lab/vkfs](https://github.com/ZeroZ-lab/vkfs) (Virtual Knowledge
File System), inspired by Mintlify's ChromaFs blog post. IndentiaAgentFS extends
the upstream project with:

- Redis Stack backend with full FS write semantics
- POSIX FUSE mount (cgofuse, Band A + B ops)
- Async Cortex indexer with debounced consumer-group
- Byte-exact reads via FileRecord content blob (chunks are index-only)
- K8s manifests + multi-stage Containerfile for scalable agent deployment

## License

MIT
