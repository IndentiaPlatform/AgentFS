//go:build fuse
// +build fuse

package fuse

import (
	"container/list"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// LocalCache stores file content on the local filesystem so that repeat reads
// hit the kernel page cache instead of round-tripping to Redis. Designed to
// live on a Kubernetes emptyDir: ephemeral, per-pod, cleaned on startup.
//
// Flow (read):
//   Open   → Get(slug, expectedMtime) → hit: serve from local fd (kernel cache)
//                                        miss/stale: fetch from Redis → Put
//   Read   → (never hits the cache directly; FUSE per-FH buffer holds bytes
//            that were loaded through Get at Open time)
//
// Flow (write):
//   Release → Put(slug, content, mtime)   (mirrors Redis write-back)
//
// Invalidation across pods is via Redis pub/sub on agentfs:<tenant>:inval.
// Subscribers call Invalidate(slug) on receipt.
type LocalCache struct {
	root     string
	maxBytes int64

	mu       sync.Mutex
	entries  map[string]*cacheEntry
	lru      *list.List
	curBytes int64
	hits     uint64
	misses   uint64
}

// LocalCacheConfig configures a LocalCache. Zero-value disables caching.
type LocalCacheConfig struct {
	Dir      string // e.g. "/var/cache/agentfs" (ideally a tmpfs / emptyDir)
	MaxBytes int64  // cap before LRU eviction; default 2 GiB
}

type cacheEntry struct {
	slug    string
	size    int64
	path    string
	mtime   time.Time
	lruElem *list.Element
}

// NewLocalCache opens (or creates) the cache directory. If cfg.Dir is empty,
// returns (nil, nil) — caller can handle nil cache as a no-op.
func NewLocalCache(cfg LocalCacheConfig) (*LocalCache, error) {
	if cfg.Dir == "" {
		return nil, nil
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	// Wipe existing entries. We can't trust them across restarts because we
	// have no persistent map of slug→mtime outside memory.
	entries, _ := os.ReadDir(cfg.Dir)
	for _, e := range entries {
		if !e.IsDir() {
			_ = os.Remove(filepath.Join(cfg.Dir, e.Name()))
		}
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = 2 << 30 // 2 GiB
	}
	return &LocalCache{
		root:     cfg.Dir,
		maxBytes: cfg.MaxBytes,
		entries:  make(map[string]*cacheEntry),
		lru:      list.New(),
	}, nil
}

// pathFor maps a slug to a flat directory layout using SHA-256(slug) as filename.
// Avoids creating nested dirs (the cache is intentionally shallow).
func (c *LocalCache) pathFor(slug string) string {
	h := sha256.Sum256([]byte(slug))
	return filepath.Join(c.root, hex.EncodeToString(h[:16]))
}

// Get returns cached bytes iff present AND the cached mtime matches
// expectedMtime. Stale entries are evicted on access.
// Zero-value expectedMtime means "any — return whatever you have".
func (c *LocalCache) Get(slug string, expectedMtime time.Time) ([]byte, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	e, ok := c.entries[slug]
	if ok {
		if !expectedMtime.IsZero() && !e.mtime.Equal(expectedMtime) {
			c.evictLocked(slug)
			c.misses++
			c.mu.Unlock()
			return nil, false
		}
		c.lru.MoveToFront(e.lruElem)
	}
	if !ok {
		c.misses++
		c.mu.Unlock()
		return nil, false
	}
	p := e.path
	c.hits++
	c.mu.Unlock()

	data, err := os.ReadFile(p)
	if err != nil {
		c.Invalidate(slug)
		return nil, false
	}
	return data, true
}

// Put writes content + mtime to the cache, evicting LRU entries to fit.
func (c *LocalCache) Put(slug string, content []byte, mtime time.Time) {
	if c == nil {
		return
	}
	p := c.pathFor(slug)
	if err := os.WriteFile(p, content, 0o600); err != nil {
		return
	}
	if !mtime.IsZero() {
		_ = os.Chtimes(p, mtime, mtime)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if old, ok := c.entries[slug]; ok {
		c.curBytes -= old.size
		c.lru.Remove(old.lruElem)
	}

	e := &cacheEntry{slug: slug, size: int64(len(content)), path: p, mtime: mtime}
	e.lruElem = c.lru.PushFront(e)
	c.entries[slug] = e
	c.curBytes += e.size

	for c.curBytes > c.maxBytes && c.lru.Len() > 0 {
		tail := c.lru.Back()
		victim := tail.Value.(*cacheEntry)
		c.lru.Remove(tail)
		delete(c.entries, victim.slug)
		c.curBytes -= victim.size
		_ = os.Remove(victim.path)
	}
}

// Invalidate drops the cached entry for slug. Safe to call on missing entries.
func (c *LocalCache) Invalidate(slug string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.evictLocked(slug)
}

// evictLocked — caller holds c.mu.
func (c *LocalCache) evictLocked(slug string) {
	e, ok := c.entries[slug]
	if !ok {
		return
	}
	c.lru.Remove(e.lruElem)
	delete(c.entries, slug)
	c.curBytes -= e.size
	_ = os.Remove(e.path)
}

// Stats snapshots hit/miss counters and current size.
func (c *LocalCache) Stats() (hits, misses uint64, bytes int64, entries int) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hits, c.misses, c.curBytes, len(c.entries)
}
