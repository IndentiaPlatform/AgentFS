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
| `agentfs:tree`                | String  | gzipped JSON PathTree (loaded in-memory at boot)  |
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
```

```
agentfs/
├── cmd/
│   ├── agentfs/            # CLI: ls/cat/grep/find/search/ingest
│   ├── agentfs-admin/      # init / bootstrap PathTree
│   ├── agentfs-mount/      # FUSE mount (build with -tags=fuse)
│   └── agentfs-indexer/    # Cortex push consumer
├── pkg/
│   ├── vfs/                # VirtualFS + writable API + chunker
│   ├── vectorstore/        # Redis adapter (+ SQLite, Zilliz REST/gRPC)
│   ├── fuse/               # cgofuse bindings for Band A + B ops
│   ├── indexer/            # change-stream → Cortex pusher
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
