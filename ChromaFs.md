# ChromaFs — A Virtual Filesystem over Chroma for AI Agents

> Source: [Building a Virtual Filesystem for Mintlify's AI Assistant](https://www.mintlify.com/blog/how-we-built-a-virtual-filesystem-for-our-assistant)
> Chroma filtering reference: [Chroma Docs — Filtering with Where](https://docs.trychroma.com/cloud/search-api/filtering#set-and-string-operators)

---

## 1. Problem Statement

RAG (Retrieval-Augmented Generation) works for simple lookups, but breaks down when:

- The answer spans **multiple pages** and a single top-K retrieval can't surface all relevant chunks.
- The user needs **exact syntax** that didn't land in a top-K result.
- The agent has no way to **explore** the knowledge base — only retrieve.

Mintlify's insight: **agents converge on filesystems as their primary interface** because `grep`, `cat`, `ls`, and `find` are all an agent needs. If each doc page is a file and each section is a directory, the agent can search for exact strings, read full pages, and traverse structure on its own.

---

## 2. The Container Bottleneck

The obvious approach is giving the agent a real filesystem inside an isolated sandbox (micro-VM or container). Mintlify already uses sandboxes for asynchronous background agents, but for a **frontend assistant** where a user stares at a loading spinner, it falls apart:

| Metric | Sandbox approach | ChromaFs approach |
|--------|-----------------|-------------------|
| Session creation (p90) | ~46 seconds | ~100 milliseconds |
| Marginal compute cost per conversation | Paid (VM pricing) | Zero (reuses existing Chroma infra) |
| Infrastructure | Dedicated micro-VMs per session | Shared Chroma DB |

At 850,000 conversations/month, a minimal sandbox setup (1 vCPU, 2 GiB RAM, 5-min session lifetime) would cost **>$70,000/year** based on Daytona's per-second pricing ($0.0504/h per vCPU, $0.0162/h per GiB RAM). Longer sessions double that.

Even with warm pools and container sharing in production, the point stands: **dedicated containers for reading static documentation is overkill**.

---

## 3. Core Insight: Faking a Shell

The agent doesn't need a real filesystem — it just needs the **illusion** of one. Mintlify's documentation was already indexed, chunked, and stored in a **Chroma** database to power search. ChromaFs intercepts UNIX commands and translates them into queries against that same database.

Results:
- Session creation dropped from ~46s to ~100ms
- Marginal per-conversation compute cost: **zero** (reuses existing infrastructure)

---

## 4. Architecture

### Foundation: just-bash

ChromaFs is built on **just-bash** by Vercel Labs — a TypeScript reimplementation of bash that supports `grep`, `cat`, `ls`, `find`, `cd`, and more. just-bash exposes a **pluggable `IFileSystem` interface**: it handles all the parsing, piping, and flag logic, while ChromaFs translates every underlying filesystem call into a Chroma query.

### ChromaFs Class

```typescript
export class ChromaFs implements IFileSystem {
  private files = new Set<string>();
  private dirs = new Map<string, string[]>();
  // ...
}
```

Two in-memory structures:
- `Set<string>` of file paths — for fast existence checks
- `Map<string, string[]>` mapping directories to children — for `ls`, `cd`, `find`

### Read-Only by Design

Every write operation throws `EROFS` (Read-Only File System):

```typescript
async writeFile(): Promise<void> { throw erofs(); }
async appendFile(): Promise<void> { throw erofs(); }
async mkdir(): Promise<void> { throw erofs(); }
async rm(): Promise<void> { throw erofs(); }
```

This makes the system:
- **Stateless** — no session cleanup needed
- **Safe** — one agent can never corrupt another's view
- **Immutable** — documentation is always consistent

---

## 5. Bootstrapping the Directory Tree

ChromaFs needs to know what files exist before the agent runs a single command. The entire file tree is stored as a **gzipped JSON document** (`__path_tree__`) inside the Chroma collection:

```json
{
  "auth/oauth": { "isPublic": true, "groups": [] },
  "auth/api-keys": { "isPublic": true, "groups": [] },
  "internal/billing": { "isPublic": false, "groups": ["admin", "billing"] },
  "api-reference/endpoints/users": { "isPublic": true, "groups": [] }
}
```

On init:
1. Fetch the `__path_tree__` document from Chroma
2. Decompress it
3. Build `Set<string>` of file paths and `Map<string, string[]>` of directory → children
4. Cache the tree — subsequent sessions for the same site skip the Chroma fetch entirely

Once built, `ls`, `cd`, and `find` resolve in **local memory with zero network calls**.

---

## 6. Access Control (RBAC)

The path tree includes `isPublic` and `groups` fields. Before building the file tree, ChromaFs:

1. **Prunes the file tree** based on the current user's permissions
2. **Applies a matching filter** to all subsequent Chroma queries

In a real sandbox, per-user access control would require managing Linux user groups, `chmod` permissions, or isolated container images per customer tier. In ChromaFs, it's a few lines of filtering before `buildFileTree` runs.

---

## 7. Reassembling Pages from Chunks

Pages in Chroma are split into chunks for embedding. When the agent runs `cat /auth/oauth.mdx`:

1. Normalize the path: `/auth/oauth.mdx` → slug `auth/oauth`
2. Fetch all chunks with matching `page` slug from Chroma
3. Sort by `chunk_index`
4. Join into the full page content
5. **Cache** the result — repeated reads during `grep` workflows never hit the database twice

```typescript
async readFile(path: string): Promise<string> {
  this.assertInit();
  const normalized = normalizePath(path);

  // Serve from cache or fetch from Chroma
  const slug = normalized.replace(/\.mdx$/, '').slice(1);

  // Pages are chunked in Chroma. Reassemble them on the fly:
  const results = await this.collection.get<ChunkMetadata>({
    where: { page: slug },
    include: [IncludeEnum.documents, IncludeEnum.metadatas],
  });

  const chunks = results.ids
    .map((id, i) => ({
      document: results.documents[i] ?? '',
      chunkIndex: parseInt(String(results.metadatas[i]?.chunk_index ?? 0), 10),
    }))
    .sort((a, b) => a.chunkIndex - b.chunkIndex);

  return chunks.map((c) => c.document).join('');
}
```

### Lazy Pointers

Not every file needs to exist in Chroma. **Lazy file pointers** register files that resolve on access — e.g., large OpenAPI specs stored in customers' S3 buckets. The agent sees `v2.json` in `/api-specs/`, but the content only fetches when it runs `cat`.

---

## 8. Optimizing Grep: Two-Stage Filter

`cat` and `ls` are straightforward to virtualize, but `grep -r` would be far too slow if it naively scanned every file over the network. ChromaFs uses a **two-stage filter**:

### Stage 1: Coarse Filter (Chroma query)

Chroma acts as a coarse filter that identifies **which files might contain the hit**. The grep command is parsed with `yargs-parser`, then translated into a Chroma filter:

- **Fixed strings** (`-F` / `--fixed-string`): use Chroma's `$contains` operator
- **Regex patterns**: use Chroma's `$regex` operator
- **Case-insensitive** (`-i`): applied to both operators

```typescript
const chromaFilter = toChromaFilter(
  scannedArgs.patterns,
  scannedArgs.fixedStrings,
  scannedArgs.ignoreCase
);

// 1. Coarse Filter: Ask Chroma for slugs matching the string/regex
const matchedSlugs = await chromaFs.findMatchingFiles(chromaFilter, slugsUnderDirs);
if (matchedSlugs.length === 0) return { stdout: '', exitCode: 1 };
```

### Stage 2: Fine Filter (in-memory RegExp)

Matching chunks are **bulk prefetched** into a Redis cache, then the grep command is rewritten to target only the matched files and handed back to just-bash for fine filter in-memory execution:

```typescript
// 2. Prefetch: Pull the chunked files into local cache concurrently
await chromaFs.bulkPrefetch(matchedSlugs);

// 3. Fine Filter: Narrow the arguments to ONLY the resolved hits
const matchedPaths = matchedSlugs.map((s) => '/' + s + '.mdx');
const narrowedArgs = [...args, ...matchedPaths];
// e.g. ["-i", "OAuth", "/docs/auth.mdx"]

// 4. Exec: Let the in-memory RegExp engine format the final output
return execBuiltin(narrowedArgs, ctx);
```

Large recursive queries complete in **milliseconds**.

---

## 9. Chroma Filtering Operators Reference

ChromaFs uses Chroma's `where` filtering for coarse grep. The relevant string operators:

### String Operators

| Operator | Description | Example |
|----------|-------------|---------|
| `$contains` | Substring match (case-sensitive) | `{ "page": { "$contains": "auth" } }` |
| `$regex` | Regular expression match | `{ "content": { "$regex": "oauth.*token" } }` |

### Full Operator Set

| Category | Operators |
|----------|-----------|
| **String** | `$contains`, `$regex` |
| **Numeric** | `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte` |
| **Set** | `$in`, `$nin` (value is/Isn't in a list) |
| **Logical** | `$and`, `$or`, `$not` (combine filters) |

### Filter Examples

```python
# Substring match — fixed string grep
collection.get(where={"content": {"$contains": "OAuth"}})

# Regex match — pattern grep
collection.get(where={"content": {"$regex": "auth.*token"}})

# Combined: case-insensitive simulated via $regex
collection.get(where={"content": {"$regex": "(?i)oauth"}})

# Path prefix filter — only search under /docs/auth
collection.get(where={
    "$and": [
        {"page": {"$contains": "auth"}},
        {"content": {"$contains": "OAuth"}}
    ]
})
```

---

## 10. Command → Query Mapping

| Command | Implementation | Network Calls | Notes |
|---------|---------------|---------------|-------|
| `ls <path>` | In-memory `Map<string, string[]>` lookup | 0 | PathTree loaded at init |
| `cd <path>` | Update current working directory | 0 | Pure in-memory |
| `find <path> -name <pattern>` | In-memory glob matching on `Set<string>` | 0 | No network needed |
| `stat <path>` | In-memory metadata from PathTree | 0 | Zero-latency |
| `cat <path>` | Chroma `get` by page slug, reassemble chunks | 1 | Result cached |
| `grep <pattern> <path>` | Chroma `$contains`/`$regex` → prefetch → in-memory regex | 1–2 | Two-stage filter |
| Write operations (`write`, `append`, `mkdir`, `rm`) | Throw `EROFS` | 0 | Read-only filesystem |

---

## 11. Performance Summary

| Metric | Before (Sandbox) | After (ChromaFs) |
|--------|-----------------|-------------------|
| Session creation (p90) | ~46 seconds | ~100 milliseconds |
| Marginal compute cost | ~$70K+/year (850K convos) | Zero (reuses existing infra) |
| `ls` / `find` latency | Container startup + filesystem I/O | ~0ms (in-memory) |
| `cat` latency | File read from container | 1 network call + cache |
| `grep -r` latency | Scan all files in container | 1–2 calls (coarse + fine filter) |
| Scale | 30K+ conversations/day | 30K+ conversations/day |
| User base | Hundreds of thousands | Hundreds of thousands |

---

## 12. Comparison: ChromaFs vs AgentFS

| Aspect | ChromaFs (Mintlify) | AgentFS |
|--------|---------------------|------|
| **Language** | TypeScript | Go |
| **Shell runtime** | just-bash (TS reimplementation) | Native CLI (cobra) |
| **Vector DB** | Chroma | SQLite, Zilliz, Milvus |
| **Embedding** | Pre-indexed (Chroma handles) | Pluggable (OpenAI, Cohere, Ollama, SiliconFlow) |
| **PathTree storage** | Gzipped JSON in Chroma (`__path_tree__`) | Upserted as metadata in vector store |
| **Grep strategy** | Chroma `$contains`/`$regex` → Redis cache → in-memory regex | BM25/text from vector store → in-memory regex |
| **Access control** | Built-in (isPublic, groups in PathTree) | Not yet (roadmap: multi-tenant ACL) |
| **External store** | Lazy pointers to S3 | Lazy pointers to S3 (roadmap) |
| **Caching** | Redis + in-memory | In-memory PathTree |
| **Write operations** | EROFS (read-only) | Read-only (no write commands in CLI) |
| **Session cost** | Zero (shared infra) | Zero (single binary, local) |
| **FUSE mount** | No | No |
| **API** | IFileSystem (TS interface) | Go interface (VectorStore, EmbeddingProvider) |

---

## 13. Key Design Principles

1. **Vector DB is the single source of truth** — PathTree, chunks, and metadata all live in the vector store. No separate metadata database.
2. **In-memory PathTree** — Loaded once at startup with a single network call. Navigation commands are zero-latency.
3. **Chunk-based storage** — Files are split into paragraph-aware chunks (Markdown) or line-aware chunks. Chunks are embedded and stored individually for granular retrieval.
4. **Two-stage grep** — Coarse filter from vector DB, fine filter in memory. Large recursive queries complete in milliseconds.
5. **Lazy pointers** — Large files (e.g., OpenAPI specs) are stored in S3 with a pointer in the vector DB. Content only fetches on access.
6. **Read-only** — No write operations. Stateless sessions, no cleanup, no cross-agent contamination.
7. **RBAC via PathTree** — Access control is a few lines of filtering on the tree, not Linux user groups or container images.

---

## 14. References

- **Blog post**: [How we built a virtual filesystem for our Assistant](https://www.mintlify.com/blog/how-we-built-a-virtual-filesystem-for-our-assistant)
- **Chroma filtering docs**: [Filtering with Where — Set and String Operators](https://docs.trychroma.com/cloud/search-api/filtering#set-and-string-operators)
- **just-bash**: Vercel Labs' TypeScript bash reimplementation (pluggable `IFileSystem` interface)
- **AgentFS repo**: [github.com/IndentiaPlatform/AgentFS](https://github.com/IndentiaPlatform/AgentFS)