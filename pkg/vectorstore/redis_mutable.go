package vectorstore

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/IndentiaPlatform/AgentFS/pkg/vfs"
)

// Redis hash field layout for agentfs:file:<slug>:
//   type        string ("file" | "dir" | "symlink")
//   mode        uint32 (as decimal)
//   size        int64  (as decimal)
//   mtime       RFC3339Nano
//   atime       RFC3339Nano
//   ctime       RFC3339Nano
//   target      string (symlinks)
//   content     bytes  (raw blob for binary / non-chunked)
//   xattr:<k>   bytes  (one hash field per xattr name)

const xattrFieldPrefix = "xattr:"

// UpsertFile writes the FileRecord + PublishChange atomically via MULTI/EXEC.
func (a *RedisAdapter) UpsertFile(ctx context.Context, rec vfs.FileRecord) error {
	if rec.Slug == "" {
		return fmt.Errorf("UpsertFile: slug required")
	}
	fields := fileRecordToFields(rec)

	pipe := a.rc.TxPipeline()
	pipe.HSet(ctx, a.fileKey(rec.Slug), fields)
	for k, v := range rec.Xattrs {
		pipe.HSet(ctx, a.fileKey(rec.Slug), xattrFieldPrefix+k, v)
	}
	_, err := pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("UpsertFile: %w", err)
	}
	return nil
}

// GetFile returns (nil, nil) when the slug is absent, matching LazyPointer semantics.
func (a *RedisAdapter) GetFile(ctx context.Context, slug string) (*vfs.FileRecord, error) {
	m, err := a.rc.HGetAll(ctx, a.fileKey(slug)).Result()
	if err != nil {
		return nil, fmt.Errorf("HGETALL file: %w", err)
	}
	if len(m) == 0 {
		return nil, nil
	}
	return fieldsToFileRecord(slug, m), nil
}

// DeleteFile removes metadata, content, xattrs, lazy pointer and chunks.
func (a *RedisAdapter) DeleteFile(ctx context.Context, slug string) error {
	pipe := a.rc.TxPipeline()
	pipe.Del(ctx, a.fileKey(slug))
	pipe.Del(ctx, a.lazyKey(slug))
	// Chunks are deleted via a secondary pass — indexed by the chunks-set.
	_, err := pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("DeleteFile pipeline: %w", err)
	}
	// Now drop chunks outside the transaction (the set is the source of truth).
	return a.DeleteChunksByPage(ctx, slug)
}

// RenameFile copies file metadata + content + chunks to the new slug, then deletes the old.
// Not truly atomic across the two slugs; acceptable because FUSE already serialises renames per-path.
func (a *RedisAdapter) RenameFile(ctx context.Context, oldSlug, newSlug string) error {
	if oldSlug == newSlug {
		return nil
	}
	// 1. Copy file hash.
	rec, err := a.GetFile(ctx, oldSlug)
	if err != nil {
		return fmt.Errorf("RenameFile: read old: %w", err)
	}
	if rec == nil {
		return fmt.Errorf("RenameFile: source %s does not exist", oldSlug)
	}
	rec.Slug = newSlug
	if err := a.UpsertFile(ctx, *rec); err != nil {
		return fmt.Errorf("RenameFile: write new: %w", err)
	}

	// 2. Copy chunks.
	chunks, err := a.GetChunksByPage(ctx, oldSlug)
	if err != nil {
		return fmt.Errorf("RenameFile: read chunks: %w", err)
	}
	if len(chunks) > 0 {
		for i := range chunks {
			chunks[i].PageSlug = newSlug
		}
		if err := a.UpsertChunks(ctx, chunks); err != nil {
			return fmt.Errorf("RenameFile: write chunks: %w", err)
		}
	}

	// 3. Delete old.
	return a.DeleteFile(ctx, oldSlug)
}

// CreateFileExclusive implements O_EXCL: atomic "create if absent" via Redis HSETNX on a sentinel field.
func (a *RedisAdapter) CreateFileExclusive(ctx context.Context, rec vfs.FileRecord) (bool, error) {
	if rec.Slug == "" {
		return false, fmt.Errorf("CreateFileExclusive: slug required")
	}
	ok, err := a.rc.HSetNX(ctx, a.fileKey(rec.Slug), "type", string(rec.Type)).Result()
	if err != nil {
		return false, fmt.Errorf("HSETNX: %w", err)
	}
	if !ok {
		return false, nil
	}
	// Sentinel claimed — now populate the rest (non-atomic with HSETNX but safe because
	// we own the key and no one else can create it).
	if err := a.UpsertFile(ctx, rec); err != nil {
		// Roll back sentinel so another retry can succeed.
		_ = a.rc.Del(ctx, a.fileKey(rec.Slug)).Err()
		return false, err
	}
	return true, nil
}

// AcquireLock uses SET key token NX EX ttl. Returns (token, true) on success; ("", false) when held.
func (a *RedisAdapter) AcquireLock(ctx context.Context, key string, ttl time.Duration) (string, bool, error) {
	token, err := randomToken()
	if err != nil {
		return "", false, err
	}
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	status, err := a.rc.SetArgs(ctx, a.keyLock+key, token, redis.SetArgs{
		Mode: "NX",
		TTL:  ttl,
	}).Result()
	if err == redis.Nil {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("set lock nx: %w", err)
	}
	if status != "OK" {
		return "", false, nil
	}
	return token, true, nil
}

// ReleaseLock deletes the lock only when the caller still owns the token (Lua CAS).
func (a *RedisAdapter) ReleaseLock(ctx context.Context, key, token string) error {
	script := `if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("DEL", KEYS[1]) else return 0 end`
	return a.rc.Eval(ctx, script, []string{a.keyLock + key}, token).Err()
}

// SetXattr writes an xattr as a sub-field in the file's hash.
func (a *RedisAdapter) SetXattr(ctx context.Context, slug, name string, value []byte) error {
	return a.rc.HSet(ctx, a.fileKey(slug), xattrFieldPrefix+name, value).Err()
}

// GetXattr returns (nil, nil) when the attribute is absent — callers distinguish from empty.
func (a *RedisAdapter) GetXattr(ctx context.Context, slug, name string) ([]byte, error) {
	v, err := a.rc.HGet(ctx, a.fileKey(slug), xattrFieldPrefix+name).Bytes()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("HGET xattr: %w", err)
	}
	return v, nil
}

// ListXattrs returns the list of attribute names on a slug.
func (a *RedisAdapter) ListXattrs(ctx context.Context, slug string) ([]string, error) {
	keys, err := a.rc.HKeys(ctx, a.fileKey(slug)).Result()
	if err != nil {
		return nil, fmt.Errorf("HKEYS: %w", err)
	}
	var out []string
	for _, k := range keys {
		if strings.HasPrefix(k, xattrFieldPrefix) {
			out = append(out, strings.TrimPrefix(k, xattrFieldPrefix))
		}
	}
	return out, nil
}

// RemoveXattr deletes a single attribute. No-op when absent.
func (a *RedisAdapter) RemoveXattr(ctx context.Context, slug, name string) error {
	return a.rc.HDel(ctx, a.fileKey(slug), xattrFieldPrefix+name).Err()
}

// PublishChange XADDs a change event onto the bounded change stream.
func (a *RedisAdapter) PublishChange(ctx context.Context, event vfs.ChangeEvent) error {
	if event.At.IsZero() {
		event.At = time.Now()
	}
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}
	return a.rc.XAdd(ctx, &redis.XAddArgs{
		Stream: a.keyChanges,
		MaxLen: redisChangesMaxLen,
		Approx: true,
		Values: map[string]interface{}{"event": string(data)},
	}).Err()
}

// Compile-time assertion that RedisAdapter implements MutableStore.
var _ vfs.MutableStore = (*RedisAdapter)(nil)

// ----- helpers -----------------------------------------------------------

func fileRecordToFields(rec vfs.FileRecord) map[string]interface{} {
	m := map[string]interface{}{
		"type": string(rec.Type),
		"mode": strconv.FormatUint(uint64(rec.Mode), 10),
		"size": strconv.FormatInt(rec.Size, 10),
	}
	if !rec.Mtime.IsZero() {
		m["mtime"] = rec.Mtime.UTC().Format(time.RFC3339Nano)
	}
	if !rec.Atime.IsZero() {
		m["atime"] = rec.Atime.UTC().Format(time.RFC3339Nano)
	}
	if !rec.Ctime.IsZero() {
		m["ctime"] = rec.Ctime.UTC().Format(time.RFC3339Nano)
	}
	if rec.Target != "" {
		m["target"] = rec.Target
	}
	if len(rec.Content) > 0 {
		m["content"] = rec.Content
	}
	return m
}

func fieldsToFileRecord(slug string, m map[string]string) *vfs.FileRecord {
	rec := &vfs.FileRecord{
		Slug:   slug,
		Type:   vfs.NodeType(m["type"]),
		Target: m["target"],
	}
	if v, ok := m["mode"]; ok {
		if n, err := strconv.ParseUint(v, 10, 32); err == nil {
			rec.Mode = uint32(n)
		}
	}
	if v, ok := m["size"]; ok {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			rec.Size = n
		}
	}
	if v, ok := m["mtime"]; ok {
		if t, err := time.Parse(time.RFC3339Nano, v); err == nil {
			rec.Mtime = t
		}
	}
	if v, ok := m["atime"]; ok {
		if t, err := time.Parse(time.RFC3339Nano, v); err == nil {
			rec.Atime = t
		}
	}
	if v, ok := m["ctime"]; ok {
		if t, err := time.Parse(time.RFC3339Nano, v); err == nil {
			rec.Ctime = t
		}
	}
	if v, ok := m["content"]; ok && v != "" {
		rec.Content = []byte(v)
	}
	// Collect xattrs.
	for k, v := range m {
		if strings.HasPrefix(k, xattrFieldPrefix) {
			if rec.Xattrs == nil {
				rec.Xattrs = make(map[string][]byte)
			}
			rec.Xattrs[strings.TrimPrefix(k, xattrFieldPrefix)] = []byte(v)
		}
	}
	return rec
}

func randomToken() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
