package vectorstore

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"gitlab.lvm.local/indentia/agentfs/pkg/vfs"
)

// ensureFTIndex creates the RediSearch index used for text + vector search.
// Schema:
//   prefix "agentfs:chunk:"
//   TEXT    text                (weighted 1.0, phonetic off)
//   TAG     page_slug           SEPARATOR "/"   (enables "prefix" search via tag)
//   NUMERIC chunk_index SORTABLE
//   VECTOR  embedding HNSW      DIM <dimension> DISTANCE_METRIC COSINE TYPE FLOAT32
// If the index already exists with compatible schema, FT.CREATE returns "already exists" which we treat as success.
func (a *RedisAdapter) ensureFTIndex(ctx context.Context) error {
	args := []interface{}{
		"FT.CREATE", redisIdxChunks,
		"ON", "HASH",
		"PREFIX", "1", redisKeyChunk,
		"SCHEMA",
		"text", "TEXT", "WEIGHT", "1.0",
		"page_slug", "TAG", "SEPARATOR", "/",
		"chunk_index", "NUMERIC", "SORTABLE",
		"embedding", "VECTOR", "HNSW", "6",
		"TYPE", "FLOAT32",
		"DIM", strconv.Itoa(a.dimension),
		"DISTANCE_METRIC", "COSINE",
	}
	err := a.rc.Do(ctx, args...).Err()
	if err == nil {
		return nil
	}
	// Treat "already exists" as success — idempotent.
	if strings.Contains(err.Error(), "Index already exists") ||
		strings.Contains(err.Error(), "already exists") {
		return nil
	}
	return err
}

// SearchText performs a full-text search via FT.SEARCH.
// Falls back to an SMEMBERS-scan on vanilla Redis / miniredis (no RediSearch module).
func (a *RedisAdapter) SearchText(ctx context.Context, pattern string, filter vfs.PathFilter, limit int) ([]vfs.Chunk, error) {
	if limit <= 0 {
		limit = 50
	}

	if !a.hasFTIndex {
		return a.searchTextFallback(ctx, pattern, filter, limit)
	}

	q := buildTextQuery(pattern, filter)
	raw, err := a.rc.Do(ctx, "FT.SEARCH", redisIdxChunks, q,
		"LIMIT", "0", strconv.Itoa(limit),
		"RETURN", "4", "id", "page_slug", "chunk_index", "text",
	).Result()
	if err != nil {
		return nil, fmt.Errorf("FT.SEARCH: %w", err)
	}
	return parseFTSearchChunks(raw)
}

// SearchVector performs HNSW KNN search via FT.SEARCH with a $vec param.
func (a *RedisAdapter) SearchVector(ctx context.Context, queryVec []float32, filter vfs.PathFilter, topK int) ([]vfs.SearchHit, error) {
	if topK <= 0 {
		topK = 10
	}
	if !a.hasFTIndex {
		return nil, fmt.Errorf("SearchVector requires RediSearch (Redis Stack); vanilla Redis not supported")
	}

	prefix := buildTagPrefix(filter.PathPrefix)
	query := fmt.Sprintf("%s=>[KNN %d @embedding $vec AS __score]", prefix, topK)

	raw, err := a.rc.Do(ctx, "FT.SEARCH", redisIdxChunks, query,
		"PARAMS", "2", "vec", encodeFloat32Blob(queryVec),
		"SORTBY", "__score",
		"RETURN", "5", "id", "page_slug", "chunk_index", "text", "__score",
		"LIMIT", "0", strconv.Itoa(topK),
		"DIALECT", "2",
	).Result()
	if err != nil {
		return nil, fmt.Errorf("FT.SEARCH KNN: %w", err)
	}
	chunks, scores, err := parseFTSearchHits(raw)
	if err != nil {
		return nil, err
	}
	hits := make([]vfs.SearchHit, len(chunks))
	for i, c := range chunks {
		hits[i] = vfs.SearchHit{Chunk: c, Score: scores[i]}
	}
	return hits, nil
}

// SearchHybrid combines text filter with KNN in the pre-filter position.
// Syntax: (@text:pattern @page_slug:{prefix*})=>[KNN topK @embedding $vec]
func (a *RedisAdapter) SearchHybrid(ctx context.Context, queryVec []float32, pattern string, filter vfs.PathFilter, topK int) ([]vfs.SearchHit, error) {
	if topK <= 0 {
		topK = 10
	}
	if !a.hasFTIndex {
		return nil, fmt.Errorf("SearchHybrid requires RediSearch (Redis Stack)")
	}
	pre := buildTextQuery(pattern, filter)
	query := fmt.Sprintf("(%s)=>[KNN %d @embedding $vec AS __score]", pre, topK)

	raw, err := a.rc.Do(ctx, "FT.SEARCH", redisIdxChunks, query,
		"PARAMS", "2", "vec", encodeFloat32Blob(queryVec),
		"SORTBY", "__score",
		"RETURN", "5", "id", "page_slug", "chunk_index", "text", "__score",
		"LIMIT", "0", strconv.Itoa(topK),
		"DIALECT", "2",
	).Result()
	if err != nil {
		return nil, fmt.Errorf("FT.SEARCH HYBRID: %w", err)
	}
	chunks, scores, err := parseFTSearchHits(raw)
	if err != nil {
		return nil, err
	}
	hits := make([]vfs.SearchHit, len(chunks))
	for i, c := range chunks {
		hits[i] = vfs.SearchHit{Chunk: c, Score: scores[i]}
	}
	return hits, nil
}

// --- query builders -------------------------------------------------------

// buildTagPrefix builds `@page_slug:{prefix*}` or `*` when no prefix.
// Slashes in the path need escaping because SEPARATOR "/" splits tags on /.
// Strategy: match on the root-segment as tag-prefix; further refinement is up to the caller.
func buildTagPrefix(pathPrefix string) string {
	if pathPrefix == "" || pathPrefix == "/" {
		return "*"
	}
	// Trim leading slash so `/docs/auth` → `docs` as the first tag segment to match.
	trim := strings.TrimPrefix(pathPrefix, "/")
	if trim == "" {
		return "*"
	}
	parts := strings.SplitN(trim, "/", 2)
	root := parts[0]
	return fmt.Sprintf("@page_slug:{%s*}", escapeTagValue(root))
}

// buildTextQuery builds a full-text + tag-prefix query for FT.SEARCH.
// Empty pattern returns `*` (match-all) combined with optional prefix filter.
func buildTextQuery(pattern string, filter vfs.PathFilter) string {
	tag := buildTagPrefix(filter.PathPrefix)

	if pattern == "" {
		return tag
	}
	esc := escapeQueryText(pattern)

	if tag == "*" {
		return fmt.Sprintf("@text:(%s)", esc)
	}
	return fmt.Sprintf("@text:(%s) %s", esc, tag)
}

// escapeQueryText escapes RediSearch query-language metachars in the user-supplied pattern.
func escapeQueryText(s string) string {
	// Escape: , . < > { } [ ] " ' : ; ! @ # $ % ^ & * ( ) - + = ~ / \
	special := `,.<>{}[]"':;!@#$%^&*()-+=~/\`
	var b strings.Builder
	for _, r := range s {
		if strings.ContainsRune(special, r) {
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}

// escapeTagValue escapes the subset of chars RediSearch TAG lookups treat as special.
func escapeTagValue(s string) string {
	special := `,.<>{}[]"':;!@#$%^&*()-+=~/\`
	var b strings.Builder
	for _, r := range s {
		if strings.ContainsRune(special, r) {
			b.WriteByte('\\')
		}
		b.WriteRune(r)
	}
	return b.String()
}

// --- FT.SEARCH response parser -------------------------------------------

// FT.SEARCH with RETURN returns: [count, key1, [f1, v1, …], key2, [f1, v1, …], …]
func parseFTSearchChunks(raw interface{}) ([]vfs.Chunk, error) {
	entries, err := ftSearchEntries(raw)
	if err != nil {
		return nil, err
	}
	out := make([]vfs.Chunk, 0, len(entries))
	for _, e := range entries {
		c := vfs.Chunk{
			ID:       e["id"],
			PageSlug: e["page_slug"],
			Text:     e["text"],
		}
		if v, ok := e["chunk_index"]; ok {
			if n, convErr := strconv.Atoi(v); convErr == nil {
				c.ChunkIndex = n
			}
		}
		out = append(out, c)
	}
	return out, nil
}

func parseFTSearchHits(raw interface{}) ([]vfs.Chunk, []float32, error) {
	entries, err := ftSearchEntries(raw)
	if err != nil {
		return nil, nil, err
	}
	chunks := make([]vfs.Chunk, 0, len(entries))
	scores := make([]float32, 0, len(entries))
	for _, e := range entries {
		c := vfs.Chunk{
			ID:       e["id"],
			PageSlug: e["page_slug"],
			Text:     e["text"],
		}
		if v, ok := e["chunk_index"]; ok {
			if n, convErr := strconv.Atoi(v); convErr == nil {
				c.ChunkIndex = n
			}
		}
		var score float32
		if v, ok := e["__score"]; ok {
			if f, convErr := strconv.ParseFloat(v, 32); convErr == nil {
				score = float32(f)
			}
		}
		chunks = append(chunks, c)
		scores = append(scores, score)
	}
	return chunks, scores, nil
}

// ftSearchEntries normalises the heterogeneous FT.SEARCH reply shape into []map[field]value.
func ftSearchEntries(raw interface{}) ([]map[string]string, error) {
	arr, ok := raw.([]interface{})
	if !ok {
		return nil, fmt.Errorf("unexpected FT.SEARCH reply: %T", raw)
	}
	if len(arr) == 0 {
		return nil, nil
	}
	// arr[0] is total count — skip. Then alternating key,fields pairs.
	out := make([]map[string]string, 0, (len(arr)-1)/2)
	for i := 1; i+1 < len(arr); i += 2 {
		fields, ok := arr[i+1].([]interface{})
		if !ok {
			continue
		}
		m := make(map[string]string, len(fields)/2)
		for j := 0; j+1 < len(fields); j += 2 {
			k, _ := fields[j].(string)
			v, _ := fields[j+1].(string)
			m[k] = v
		}
		out = append(out, m)
	}
	return out, nil
}

// --- fallback for vanilla Redis / miniredis (used in unit tests) ----------

// searchTextFallback scans every file's chunks and matches the literal substring.
// Path-prefix filtering is applied before the scan. Slow but correct.
func (a *RedisAdapter) searchTextFallback(ctx context.Context, pattern string, filter vfs.PathFilter, limit int) ([]vfs.Chunk, error) {
	// Find candidate slugs by scanning set keys agentfs:chunks:*
	var candidates []string
	iter := a.rc.Scan(ctx, 0, redisKeyChunks+"*", 0).Iterator()
	for iter.Next(ctx) {
		key := iter.Val()
		slug := strings.TrimPrefix(key, redisKeyChunks)
		if filter.PathPrefix != "" && filter.PathPrefix != "/" && !strings.HasPrefix(slug, filter.PathPrefix) {
			continue
		}
		candidates = append(candidates, slug)
	}
	if err := iter.Err(); err != nil {
		return nil, fmt.Errorf("SCAN chunks sets: %w", err)
	}
	sort.Strings(candidates)

	var out []vfs.Chunk
	for _, slug := range candidates {
		chunks, err := a.GetChunksByPage(ctx, slug)
		if err != nil {
			return nil, err
		}
		for _, c := range chunks {
			if pattern == "" || strings.Contains(c.Text, pattern) {
				out = append(out, c)
				if len(out) >= limit {
					return out, nil
				}
			}
		}
	}
	return out, nil
}
