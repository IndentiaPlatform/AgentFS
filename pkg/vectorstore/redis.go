package vectorstore

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"gitlab.lvm.local/indentia/agentfs/pkg/vfs"
)

// DefaultKeyPrefix is the Redis keyspace root. Override via RedisConfig.Tenant
// to isolate multiple agent-pods on the same Redis (keys become
// agentfs:<tenant>:file:..., agentfs:<tenant>:changes, ...).
const (
	DefaultKeyPrefix   = "agentfs:"
	redisChangesMaxLen = 100000
)

// RedisAdapter implements VectorStore backed by Redis Stack (RediSearch + Hashes + Streams).
type RedisAdapter struct {
	rc        *redis.Client
	dimension int
	// hasFTIndex is true when RediSearch is available and the FT index is ensured.
	// Unit tests against miniredis set this to false and search ops fall back to naive scan.
	hasFTIndex bool

	// Per-instance key namespace. When tenant == "" these fall back to
	// "agentfs:...". When tenant == "alpha" they become "agentfs:alpha:...".
	keyPrefix    string
	keyTree      string
	keyFile      string // "<prefix>file:"
	keyChunk     string // "<prefix>chunk:"
	keyChunks    string // "<prefix>chunks:"
	keyLazy      string // "<prefix>lazy:"
	keyLock      string // "<prefix>lock:"
	keyChanges   string
	idxChunksKey string
}

// RedisConfig holds configuration for the Redis adapter.
type RedisConfig struct {
	Addr      string        // e.g. "localhost:6379"
	Password  string        // optional
	DB        int           // logical DB
	Dimension int           // embedding dimension (for HNSW index)
	Timeout   time.Duration // request timeout (default 10s)
	// Tenant isolates keys on a shared Redis: keys become "agentfs:<tenant>:...".
	// Leave empty for the single-tenant default "agentfs:..." namespace.
	Tenant string
	// DisableFTIndex skips FT.CREATE at startup (useful for miniredis or vanilla Redis).
	DisableFTIndex bool
}

// NewRedisAdapter creates a new Redis-backed vector store.
func NewRedisAdapter(cfg RedisConfig) (*RedisAdapter, error) {
	if cfg.Addr == "" {
		return nil, fmt.Errorf("redis.addr is required")
	}
	if cfg.Dimension <= 0 {
		return nil, fmt.Errorf("redis.dimension must be > 0")
	}
	timeout := cfg.Timeout
	if timeout == 0 {
		timeout = 10 * time.Second
	}

	rc := redis.NewClient(&redis.Options{
		Addr:         cfg.Addr,
		Password:     cfg.Password,
		DB:           cfg.DB,
		DialTimeout:  timeout,
		ReadTimeout:  timeout,
		WriteTimeout: timeout,
	})

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := rc.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("redis ping: %w", err)
	}

	prefix := DefaultKeyPrefix
	if t := strings.TrimSpace(cfg.Tenant); t != "" {
		prefix = DefaultKeyPrefix + strings.Trim(t, ":") + ":"
	}
	a := &RedisAdapter{
		rc:           rc,
		dimension:    cfg.Dimension,
		keyPrefix:    prefix,
		keyTree:      prefix + "tree",
		keyFile:      prefix + "file:",
		keyChunk:     prefix + "chunk:",
		keyChunks:    prefix + "chunks:",
		keyLazy:      prefix + "lazy:",
		keyLock:      prefix + "lock:",
		keyChanges:   prefix + "changes",
		idxChunksKey: prefix + "idx:chunks",
	}

	if !cfg.DisableFTIndex {
		if err := a.ensureFTIndex(ctx); err != nil {
			// RediSearch not loaded → fall back to naive scan. Log-worthy but not fatal.
			if !isUnknownCommandErr(err) {
				return nil, fmt.Errorf("ensure FT index: %w", err)
			}
		} else {
			a.hasFTIndex = true
		}
	}

	return a, nil
}

// Close closes the underlying redis client.
func (a *RedisAdapter) Close() error {
	return a.rc.Close()
}

// Client exposes the raw client for the indexer (stream consumer) and tests.
func (a *RedisAdapter) Client() *redis.Client {
	return a.rc
}

// isUnknownCommandErr returns true when the server doesn't know an FT.* / module command.
func isUnknownCommandErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "unknown command") ||
		strings.Contains(msg, "ERR Unknown command") ||
		strings.Contains(msg, "module")
}

// ChunksSetKey returns the Redis key for a file's chunks-set (exported for the indexer).
func (a *RedisAdapter) chunksSetKey(slug string) string { return a.keyChunks + slug }

// fileKey returns the Redis hash key for a file's metadata+content.
func (a *RedisAdapter) fileKey(slug string) string { return a.keyFile + slug }

// chunkKey returns the Redis hash key for a single chunk.
func (a *RedisAdapter) chunkKey(slug string, idx int) string {
	return fmt.Sprintf("%s%s:%d", a.keyChunk, slug, idx)
}

// lazyKey returns the Redis hash key for a lazy pointer.
func (a *RedisAdapter) lazyKey(slug string) string { return a.keyLazy + slug }

// KeyPrefix exposes the active prefix so the indexer can key vkfs:... correctly.
func (a *RedisAdapter) KeyPrefix() string { return a.keyPrefix }

// ChangesStream exposes the change-stream key.
func (a *RedisAdapter) ChangesStream() string { return a.keyChanges }

// Compile-time assertion that RedisAdapter satisfies VectorStore.
var _ vfs.VectorStore = (*RedisAdapter)(nil)

// --- stub methods so the compile-time assertion passes until the ops PRs land ---

// UpsertPathTree stores the complete file tree as a gzipped JSON string at agentfs:tree.
func (a *RedisAdapter) UpsertPathTree(ctx context.Context, tree vfs.PathTree) error {
	raw, err := json.Marshal(tree)
	if err != nil {
		return fmt.Errorf("marshal PathTree: %w", err)
	}

	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write(raw); err != nil {
		return fmt.Errorf("gzip PathTree: %w", err)
	}
	if err := gz.Close(); err != nil {
		return fmt.Errorf("gzip close: %w", err)
	}

	return a.rc.Set(ctx, a.keyTree, buf.Bytes(), 0).Err()
}

// GetPathTree loads and decompresses the PathTree from agentfs:tree.
// Returns an empty (but non-nil) tree if the key does not exist, so `agentfs-admin init` can bootstrap.
func (a *RedisAdapter) GetPathTree(ctx context.Context) (vfs.PathTree, error) {
	data, err := a.rc.Get(ctx, a.keyTree).Bytes()
	if err == redis.Nil {
		return vfs.PathTree{}, fmt.Errorf("PathTree not found - run agentfs-admin init first")
	}
	if err != nil {
		return vfs.PathTree{}, fmt.Errorf("redis GET tree: %w", err)
	}

	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return vfs.PathTree{}, fmt.Errorf("gzip reader: %w", err)
	}
	defer gz.Close()

	raw, err := io.ReadAll(gz)
	if err != nil {
		return vfs.PathTree{}, fmt.Errorf("gunzip PathTree: %w", err)
	}

	var tree vfs.PathTree
	if err := json.Unmarshal(raw, &tree); err != nil {
		return vfs.PathTree{}, fmt.Errorf("unmarshal PathTree: %w", err)
	}
	return tree, nil
}
// UpsertChunks writes chunks in a single pipelined transaction per slug:
//   HSET agentfs:chunk:<slug>:<idx> text=<…> chunk_index=<…> page_slug=<…> metadata=<json> embedding=<float32 blob>
//   SADD agentfs:chunks:<slug> <idx>
// Chunks without embeddings are allowed — the indexer back-fills later.
func (a *RedisAdapter) UpsertChunks(ctx context.Context, chunks []vfs.Chunk) error {
	if len(chunks) == 0 {
		return nil
	}

	pipe := a.rc.TxPipeline()
	for _, c := range chunks {
		key := a.chunkKey(c.PageSlug, c.ChunkIndex)
		fields := map[string]interface{}{
			"id":          c.ID,
			"page_slug":   c.PageSlug,
			"chunk_index": c.ChunkIndex,
			"text":        c.Text,
		}
		if len(c.Embedding) > 0 {
			fields["embedding"] = encodeFloat32Blob(c.Embedding)
		}
		if len(c.Metadata) > 0 {
			mdJSON, err := json.Marshal(c.Metadata)
			if err != nil {
				return fmt.Errorf("marshal metadata for %s: %w", c.ID, err)
			}
			fields["metadata"] = string(mdJSON)
		}
		pipe.HSet(ctx, key, fields)
		pipe.SAdd(ctx, a.chunksSetKey(c.PageSlug), c.ChunkIndex)
	}

	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("redis pipeline UpsertChunks: %w", err)
	}
	return nil
}

// GetChunksByPage fetches all chunks for a file, sorted by chunk_index ascending.
func (a *RedisAdapter) GetChunksByPage(ctx context.Context, pageSlug string) ([]vfs.Chunk, error) {
	indices, err := a.rc.SMembers(ctx, a.chunksSetKey(pageSlug)).Result()
	if err != nil {
		return nil, fmt.Errorf("redis SMEMBERS %s: %w", pageSlug, err)
	}
	if len(indices) == 0 {
		return nil, nil
	}

	pipe := a.rc.Pipeline()
	cmds := make([]*redis.MapStringStringCmd, len(indices))
	for i, idxStr := range indices {
		idx, convErr := strconv.Atoi(idxStr)
		if convErr != nil {
			return nil, fmt.Errorf("bad chunk index %q in set: %w", idxStr, convErr)
		}
		cmds[i] = pipe.HGetAll(ctx, a.chunkKey(pageSlug, idx))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("redis pipeline HGETALL: %w", err)
	}

	out := make([]vfs.Chunk, 0, len(cmds))
	for _, cmd := range cmds {
		m, err := cmd.Result()
		if err != nil {
			return nil, fmt.Errorf("HGETALL: %w", err)
		}
		if len(m) == 0 {
			continue // set pointed at a missing hash — tolerated
		}
		c := vfs.Chunk{
			ID:       m["id"],
			PageSlug: m["page_slug"],
			Text:     m["text"],
		}
		if v, ok := m["chunk_index"]; ok {
			if idx, convErr := strconv.Atoi(v); convErr == nil {
				c.ChunkIndex = idx
			}
		}
		if v, ok := m["embedding"]; ok && v != "" {
			c.Embedding = decodeFloat32Blob([]byte(v))
		}
		if v, ok := m["metadata"]; ok && v != "" {
			_ = json.Unmarshal([]byte(v), &c.Metadata)
		}
		out = append(out, c)
	}

	sort.Slice(out, func(i, j int) bool { return out[i].ChunkIndex < out[j].ChunkIndex })
	return out, nil
}

// DeleteChunksByPage removes every chunk-hash and the set itself.
func (a *RedisAdapter) DeleteChunksByPage(ctx context.Context, pageSlug string) error {
	indices, err := a.rc.SMembers(ctx, a.chunksSetKey(pageSlug)).Result()
	if err != nil {
		return fmt.Errorf("redis SMEMBERS: %w", err)
	}
	pipe := a.rc.TxPipeline()
	for _, idxStr := range indices {
		idx, convErr := strconv.Atoi(idxStr)
		if convErr != nil {
			continue
		}
		pipe.Del(ctx, a.chunkKey(pageSlug, idx))
	}
	pipe.Del(ctx, a.chunksSetKey(pageSlug))
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("redis pipeline DeleteChunksByPage: %w", err)
	}
	return nil
}

// encodeFloat32Blob packs a float32 slice into little-endian bytes (matches RediSearch HNSW expected layout).
func encodeFloat32Blob(vec []float32) []byte {
	buf := make([]byte, len(vec)*4)
	for i, v := range vec {
		binary.LittleEndian.PutUint32(buf[i*4:], math.Float32bits(v))
	}
	return buf
}

// decodeFloat32Blob is the inverse of encodeFloat32Blob.
func decodeFloat32Blob(data []byte) []float32 {
	n := len(data) / 4
	out := make([]float32, n)
	for i := 0; i < n; i++ {
		out[i] = math.Float32frombits(binary.LittleEndian.Uint32(data[i*4:]))
	}
	return out
}
// UpsertLazyPointer stores an S3-style external-content reference.
func (a *RedisAdapter) UpsertLazyPointer(ctx context.Context, pointer vfs.LazyPointer) error {
	if pointer.PageSlug == "" {
		return fmt.Errorf("lazy pointer: page_slug required")
	}
	fields := map[string]interface{}{
		"page_slug":    pointer.PageSlug,
		"external_url": pointer.ExternalURL,
		"size":         pointer.Size,
	}
	return a.rc.HSet(ctx, a.lazyKey(pointer.PageSlug), fields).Err()
}

// GetLazyPointer returns (nil, nil) when no lazy pointer exists for the slug — matches SQLite/Zilliz semantics.
func (a *RedisAdapter) GetLazyPointer(ctx context.Context, pageSlug string) (*vfs.LazyPointer, error) {
	m, err := a.rc.HGetAll(ctx, a.lazyKey(pageSlug)).Result()
	if err != nil {
		return nil, fmt.Errorf("redis HGETALL lazy: %w", err)
	}
	if len(m) == 0 {
		return nil, nil
	}
	p := &vfs.LazyPointer{
		PageSlug:    m["page_slug"],
		ExternalURL: m["external_url"],
	}
	if v, ok := m["size"]; ok {
		if sz, convErr := strconv.ParseInt(v, 10, 64); convErr == nil {
			p.Size = sz
		}
	}
	return p, nil
}
// Search methods live in redis_search.go so the FT.SEARCH query syntax is centralised.
