# Indentia AgentFS

AgentFS is a POSIX-style filesystem for coding agents. It gives agents a real mount they can `cat`, `grep`, `find`, and `git` against, while streaming file changes into [Indentia Cortex](https://github.com/IndentiaPlatform/Cortex) for deeper semantic and graph-aware search.

AgentFS keeps the hot path simple:

- Redis stores the authoritative filesystem state and byte-exact file blobs.
- FUSE exposes that state as a normal mount such as `/mnt/agentfs`.
- `trigrep` provides a fast lexical/regex search path.
- `agentfs-indexer` asynchronously pushes file updates into Cortex.

Optional graph runtimes or proprietary backends can sit behind Cortex, but they are not shipped from this repository.

## Architecture

```text
agent tools
  cat / grep / find / git / build
          |
          v
  /mnt/agentfs (FUSE)
          |
          v
     AgentFS mount
          |
          +--> Redis Stack
          |     - path tree
          |     - file blobs
          |     - chunk index
          |     - change stream
          |
          +--> trigrep
          |     - warm lexical search
          |
          +--> agentfs-indexer
                - async push to Cortex
```

The important split is:

- Hot path: normal filesystem access backed by Redis.
- Warm path: trigram search via `/.trigrep/...` or `agentfs-grep`.
- Cold path: Cortex for semantic, dependency, and graph-style retrieval.

The hot path never waits for Cortex.

## Repository Layout

```text
cmd/
  agentfs/          CLI for ls/cat/find/grep/search/ingest/bench
  agentfs-admin/    bootstrap and admin commands
  agentfs-mount/    FUSE mount
  agentfs-indexer/  Redis change-stream consumer for Cortex
  agentfs-janitor/  shared git workspace janitor
  agentfs-mcp/      MCP server exposing AgentFS search helpers
  agentfs-grep/     grep-compatible wrapper for trigrep acceleration
  agentfs-find/     find-compatible wrapper for cache-backed trees

pkg/
  vfs/              virtual filesystem core
  vectorstore/      Redis, SQLite, Milvus, and Zilliz adapters
  fuse/             FUSE implementation and cache layers
  trigrep/          warm lexical search indexer
  indexer/          Cortex integration
  janitor/          git maintenance for shared workspaces

deploy/k8s/
  reference Kubernetes manifests
```

## What Works Today

- Read and write a shared filesystem over Redis with `agentfs-mount`
- Use `agentfs` as a CLI over Redis, SQLite, Milvus, or Zilliz backends
- Run fast lexical search with trigrep and the grep/find wrappers
- Stream updates into Cortex with `agentfs-indexer`
- Coordinate shared git workspaces with `agentfs-janitor`

## Current Boundaries

- Writable FUSE mode currently requires the Redis backend.
- SQLite, Milvus, and Zilliz work as storage/search backends for the CLI, but do not implement the full mutable mount path.
- Cortex integration is optional. If you do not run `agentfs-indexer`, the filesystem still works.

## Quick Start

### 1. Start Redis Stack

```bash
docker run --rm -d \
  --name agentfs-redis \
  -p 6379:6379 \
  redis/redis-stack-server:latest
```

### 2. Install FUSE userspace support

macOS:

```bash
brew tap macos-fuse-t/cask
brew install --cask fuse-t
```

Linux:

```bash
sudo apt-get update
sudo apt-get install -y fuse3 libfuse3-dev
```

### 3. Build the binaries

```bash
make build
make build-mount
```

### 4. Create a config file

```bash
cp config.example.yaml ~/.agentfs/config.yaml
```

Set at least:

- `vectorstore.backend=redis`
- `vectorstore.redis.addr=localhost:6379`
- one embedding provider

### 5. Bootstrap the path tree

```bash
./bin/agentfs-admin init
```

### 6. Mount the filesystem

```bash
mkdir -p /mnt/agentfs
./bin/agentfs-mount /mnt/agentfs
```

### 7. Optionally start Cortex indexing

```bash
./bin/agentfs-indexer
```

### 8. Use the mount

```bash
echo "hello" > /mnt/agentfs/hello.md
cat /mnt/agentfs/hello.md
grep -r hello /mnt/agentfs
```

## CLI Examples

```bash
agentfs ls /
agentfs stat /docs/readme.md
agentfs cat /docs/readme.md
agentfs find /docs -name "*.md"
agentfs grep "embedding" /docs
agentfs search "how does the indexer work" /docs --top-k 5
agentfs ingest ./local-docs /docs
```

## Configuration

`config.example.yaml` contains a complete public example. The main knobs are:

- `vectorstore.backend`: `redis`, `sqlite`, `milvus`, or `zilliz`
- `embedding.provider`: `ollama`, `openai`, `cohere`, or `siliconflow`
- `fuse.cache_dir`: node-local cache for repeated reads
- `fuse.prefetch_globs`: startup prefetch for frequently-read files such as git pack files
- `trigrep.enabled`: enable warm lexical search
- `indexer.cortex_url`: Cortex API base URL

AgentFS reads config from:

1. `AGENTFS_CONFIG`
2. `~/.agentfs/config.yaml`

## Kubernetes

Reference manifests live in [`deploy/k8s`](./deploy/k8s):

- [`redis-stack.yaml`](./deploy/k8s/redis-stack.yaml)
- [`agentfs-indexer.yaml`](./deploy/k8s/agentfs-indexer.yaml)
- [`agent-pod-sample.yaml`](./deploy/k8s/agent-pod-sample.yaml)
- [`README.md`](./deploy/k8s/README.md)

The manifests are intentionally generic:

- no GitLab references
- no internal registries
- no organization-specific secret managers

Update image tags and secret sources to match your environment.

## Container Images

The `Containerfile` builds two public images:

- `ghcr.io/indentiaplatform/agentfs:latest`
- `ghcr.io/indentiaplatform/agentfs-mount:latest`

Build them locally with:

```bash
docker build --target runtime -t ghcr.io/indentiaplatform/agentfs:latest .
docker build --target mount -t ghcr.io/indentiaplatform/agentfs-mount:latest .
```

## Performance Notes

AgentFS is optimized for coding-agent workflows, especially shared workspaces.

- Keep `.git` on the mount and working trees on local scratch space when possible.
- Enable `fuse.cache_dir` for read-heavy workloads.
- Prefetch git pack files with `fuse.prefetch_globs`.
- Run `agentfs-janitor` with periodic `git gc` so shared repositories stay packed.

## Development

```bash
make build
make test
```

Selected commands:

```bash
go test ./...
go test ./pkg/...
go test ./tests/...
make fuse-test-docker
```

## Related Repositories

- AgentFS: <https://github.com/IndentiaPlatform/AgentFS>
- Cortex: <https://github.com/IndentiaPlatform/Cortex>

## Origin

AgentFS started as an evolution of earlier agent-facing virtual filesystem prototypes. This repository is the current Indentia-maintained implementation and public home.
