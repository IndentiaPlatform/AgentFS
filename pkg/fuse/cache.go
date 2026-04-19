//go:build fuse
// +build fuse

package fuse

import (
	"sync"
	"time"

	fuselib "github.com/winfsp/cgofuse/fuse"

	"github.com/IndentiaPlatform/AgentFS/pkg/vfs"
)

// attrCache serves Getattr from a per-mount in-memory cache, avoiding a Redis
// round-trip on every stat(). A hot workload like `git status` on 2700 files
// issues ~5000 stat() calls in a burst — without caching each one paid ~2 ms
// (kernel → FUSE → redis RTT). With 30s TTL + local write-invalidation the same
// workload settles into a single warmup burst and then reads straight from Go
// memory (~µs) for the remainder.
type attrCache struct {
	ttl time.Duration

	mu      sync.RWMutex
	entries map[string]attrCacheEntry
}

// shortNegativeTTL caps how long we cache an ENOENT for paths that match
// transient lock-file patterns. Git probes `.git/index.lock` constantly; a
// 50ms cache window collapses tens of probes per second into one Redis
// round-trip while still expiring fast enough that a real lock acquisition
// is observed within the next git op.
const shortNegativeTTL = 50 * time.Millisecond

type attrCacheEntry struct {
	stat     fuselib.Stat_t
	expires  time.Time
	negative bool // true when the path does not exist
}

func newAttrCache(ttl time.Duration) *attrCache {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	return &attrCache{ttl: ttl, entries: make(map[string]attrCacheEntry)}
}

// get returns (stat, exists-in-cache, path-is-negative).
func (c *attrCache) get(path string) (fuselib.Stat_t, bool, bool) {
	c.mu.RLock()
	e, ok := c.entries[path]
	c.mu.RUnlock()
	if !ok {
		return fuselib.Stat_t{}, false, false
	}
	if time.Now().After(e.expires) {
		c.mu.Lock()
		delete(c.entries, path)
		c.mu.Unlock()
		return fuselib.Stat_t{}, false, false
	}
	return e.stat, true, e.negative
}

func (c *attrCache) put(path string, stat fuselib.Stat_t) {
	c.mu.Lock()
	c.entries[path] = attrCacheEntry{stat: stat, expires: time.Now().Add(c.ttl)}
	c.mu.Unlock()
}

func (c *attrCache) putNegative(path string) {
	ttl := c.ttl
	if isProbeLockPath(path) {
		// Lock-file probes get a much shorter window — still beats a Redis
		// RTT per probe, but the cache flushes well before any reasonable
		// lock acquire would matter.
		ttl = shortNegativeTTL
	}
	c.mu.Lock()
	c.entries[path] = attrCacheEntry{expires: time.Now().Add(ttl), negative: true}
	c.mu.Unlock()
}

// isProbeLockPath reports whether path matches a transient sentinel that
// gets stat()'d in tight loops (git's index.lock probe is the canonical
// case — agents running `git status` after every edit hit this thousands
// of times per minute). Caching ENOENT for ~50ms collapses the probe storm
// without delaying real lock acquisition observably.
func isProbeLockPath(path string) bool {
	switch {
	case len(path) >= 5 && path[len(path)-5:] == ".lock":
		return true
	case len(path) >= 4 && path[len(path)-4:] == ".swp":
		return true
	case len(path) >= 1 && path[len(path)-1] == '~':
		return true
	}
	return false
}

// invalidate drops a single path. Used after local mutations that change attrs.
func (c *attrCache) invalidate(path string) {
	c.mu.Lock()
	delete(c.entries, path)
	c.mu.Unlock()
}

// invalidatePrefix drops every entry whose path starts with prefix+"/". Used
// after recursive mutations (Rename of a directory).
func (c *attrCache) invalidatePrefix(prefix string) {
	c.mu.Lock()
	for p := range c.entries {
		if p == prefix || (len(p) > len(prefix) && p[len(prefix)] == '/' && p[:len(prefix)] == prefix) {
			delete(c.entries, p)
		}
	}
	c.mu.Unlock()
}

// readdirCache caches directory listings with TTL. Key = dir path.
type readdirCache struct {
	ttl time.Duration

	mu      sync.RWMutex
	entries map[string]readdirEntry
}

type readdirEntry struct {
	nodes   []vfs.VirtualNode
	expires time.Time
}

func newReaddirCache(ttl time.Duration) *readdirCache {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	return &readdirCache{ttl: ttl, entries: make(map[string]readdirEntry)}
}

func (c *readdirCache) get(path string) ([]vfs.VirtualNode, bool) {
	c.mu.RLock()
	e, ok := c.entries[path]
	c.mu.RUnlock()
	if !ok {
		return nil, false
	}
	if time.Now().After(e.expires) {
		c.mu.Lock()
		delete(c.entries, path)
		c.mu.Unlock()
		return nil, false
	}
	return e.nodes, true
}

func (c *readdirCache) put(path string, nodes []vfs.VirtualNode) {
	cp := make([]vfs.VirtualNode, len(nodes))
	copy(cp, nodes)
	c.mu.Lock()
	c.entries[path] = readdirEntry{nodes: cp, expires: time.Now().Add(c.ttl)}
	c.mu.Unlock()
}

// invalidate drops a directory's listing plus its parent (since adding/removing
// a child changes the parent's readdir result).
func (c *readdirCache) invalidate(path string) {
	c.mu.Lock()
	delete(c.entries, path)
	// Parent invalidation: strip last /segment
	for i := len(path) - 1; i >= 0; i-- {
		if path[i] == '/' {
			parent := path[:i]
			if parent == "" {
				parent = "/"
			}
			delete(c.entries, parent)
			break
		}
	}
	c.mu.Unlock()
}

// invalidatePrefix drops every cached directory whose path starts with prefix.
func (c *readdirCache) invalidatePrefix(prefix string) {
	c.mu.Lock()
	for p := range c.entries {
		if p == prefix || (len(p) > len(prefix) && p[len(prefix)] == '/' && p[:len(prefix)] == prefix) {
			delete(c.entries, p)
		}
	}
	c.mu.Unlock()
}
