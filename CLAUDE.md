# CLAUDE.md — working notes for AI agents on this repo

This file is auto-loaded by Claude Code / other tooling when editing
IndentiaAgentFS. Keep it short and operational.

## Three-layer model

```
Agent POSIX  ──►  Redis (hot, sub-ms bytes)
                   │
                   ├──►  trigrep (warm, ~40ms regex/literal via /.trigrep/<q>/)
                   │
                   └──►  Cortex (cold, semantic/graph/wiki via MCP)
```

Don't duplicate work across layers. When tempted to add new search features,
ask: does this belong in **hot** (Redis adapter), **warm** (trigrep indexer),
or **cold** (Cortex)?

## Multi-pod + git caveats

When N pods share one AgentFS workspace:

- **Serialise `git gc`.** Concurrent gc across pods can corrupt `.git/objects/pack/`.
  Set `gc.auto=0` globally; let the janitor run scheduled gc under a Redis lock.
- **PathTree CAS is missing.** Under high concurrent commit load, tree-mutation
  writes race on `agentfs:tree`. Today: funnel commits through the janitor, or
  add `WATCH/MULTI` retry loops around `UpsertPathTree` (TODO).
- **.git on mount, working tree on emptyDir.** Fast-path for build-heavy agents:
  ```bash
  git -C /mnt/agentfs/repo worktree add /scratch/pod-$ID -b agent/$ID
  cd /scratch/pod-$ID && go build ./...   # hits local ext4, not FUSE
  ```
  `.git/worktrees/<id>/gitdir` + a `.git` pointer-file keep object DB + refs
  shared; per-pod builds stay node-local.
- **First clone via streaming pack** still fails (kernel FUSE loses trailing
  bytes from `git index-pack --stdin --fix-thin`). Use `git clone --local` or
  `cp -R` from a native clone to populate. See plan file §"Known caveat".

## Patterns to reuse

- Redis consumer-group loop: `pkg/indexer/indexer.go` is the reference. Copy the
  `XREADGROUP BLOCK` + `XACK` skeleton. Every new consumer uses its own `Group`
  name so each pod gets the full stream replayed.
- Leader election: `pkg/janitor/janitor.go` (Redis `SET NX EX` + Lua CAS release).
- FUSE cache invalidation: `pkg/fuse/cache.go` — invalidate on path + parent's readdir.
- Byte-exact reads: FileRecord.Content blob is source of truth. Chunks are an
  index view only (content chunker loses trailing whitespace).

## Known hot paths

- `pkg/vfs/write.go` — `Put` is called on every FUSE Release; keep it fast.
- `pkg/fuse/ops.go::Open` — runs for every `stat()`; hits attr cache before VFS.
- `pkg/trigrep/indexer.go::applyEvent` — per change-stream event, keep allocation
  light.

## Conventions

- **Go module**: `github.com/IndentiaPlatform/AgentFS`.
- **Redis keys**: all under `agentfs:` prefix; per-tenant use `agentfs:<tenant>:...`.
- **FUSE build tag**: everything touching cgofuse sits behind `//go:build fuse`.
- **Tests**: miniredis for unit, real Redis Stack (`-tags=integration`) for vectors,
  `make fuse-test-docker` for FUSE smoke in a Linux container.
- **Config**: environment variables are public examples only; do not hard-code secrets in docs or sample manifests.

## Don'ts

- Don't add async writes to Redis. The write-back pattern (buffer + Release)
  was hard-won; don't skip the mutex or overlay map (see git-index-pack trace).
- Don't reintroduce negative caching with a non-zero TTL. Kernel FUSE already
  caches; our layer must invalidate exactly.
- Don't call into Cortex from the FUSE handler path. Cortex is eventually-consistent;
  the change-stream consumer is the only Cortex-writer.
