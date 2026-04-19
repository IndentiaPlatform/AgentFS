//go:build fuse
// +build fuse

// Package fuse exposes a VirtualFS as a POSIX filesystem via cgofuse.
//
// Supported ops are split into three bands (see plan):
//
//	Band A (MUST): Getattr, Readdir, Open/Read/Release, Create/Write/Flush/Release,
//	               Truncate, Unlink, Mkdir, Rmdir, Rename, Chmod, Utimens, Statfs, Fsync, Access.
//	Band B (STRONG): Symlink, Readlink, Xattr, O_EXCL via Create, Flock via Lock/Unlock.
//	Band C (SKIP):  Link (ENOSYS), Mknod (ENOSYS), Chown (no-op).
package fuse

import (
	"context"
	"log"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	fuselib "github.com/winfsp/cgofuse/fuse"

	"github.com/IndentiaPlatform/AgentFS/pkg/vfs"
)

// openFile tracks per-FH state: pending writes, dirty flag, pre-loaded read content.
type openFile struct {
	mu       sync.Mutex // serialises Write/Read/Truncate per FH; FUSE-T's NFS client issues parallel writes
	path     string
	content  []byte // current working buffer (reads + writes)
	dirty    bool
	readOnly bool
	mode     uint32
	excl     bool // true when created via O_EXCL
}

// AgentFuse is the cgofuse filesystem adapter.
type AgentFuse struct {
	fuselib.FileSystemBase

	vfs    *vfs.VirtualFS
	bgCtx  context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	nextFH  uint64
	openMap map[uint64]*openFile

	// dirtyMu guards dirtyByPath. When a write-FH has a pending (non-persisted)
	// buffer, any subsequent Open for the same path must see that buffer — not
	// the (stale) Redis state. This matters for git-clone's index-pack which
	// opens a second FD to read the pack file while the first FD is still
	// streaming writes.
	dirtyMu     sync.RWMutex
	dirtyByPath map[string]*openFile

	// In-process caches for Getattr + Readdir. These cut the per-op latency
	// from ~2ms (redis RTT via FUSE IPC) to ~µs for hot paths. Invalidated
	// on local mutations — see the write ops in ops.go.
	attrs    *attrCache
	readdirs *readdirCache

	// Local FS-backed content cache. On hit, file content is served by reading
	// from an ext4 path (kernel page cache warm after first read). On miss, we
	// fetch from Redis and populate the cache. May be nil when unconfigured.
	local *LocalCache

	// trigrep serves the /.trigrep/<query>/ virtual namespace. nil disables it.
	trigrep *TrigrepHandler
}

// CacheConfig tunes the in-process metadata caches + optional local FS cache.
type CacheConfig struct {
	AttrTTL    time.Duration    // Getattr cache TTL (default 30s; set <0 to disable)
	ReaddirTTL time.Duration    // Readdir cache TTL (default 30s; set <0 to disable)
	Local      LocalCacheConfig // ext4-backed content cache; zero-value disables
	Trigrep    TrigrepConfig    // /.trigrep/ virtual namespace; nil Indexer disables
}

// New creates a AgentFuse wrapping the given VirtualFS. The caller owns the VFS lifecycle.
func New(vfs *vfs.VirtualFS) *AgentFuse {
	f, _ := NewWithCache(vfs, CacheConfig{})
	return f
}

// NewWithCache creates a AgentFuse with explicit cache configuration.
func NewWithCache(vfs *vfs.VirtualFS, cc CacheConfig) (*AgentFuse, error) {
	ctx, cancel := context.WithCancel(context.Background())
	f := &AgentFuse{
		vfs:         vfs,
		bgCtx:       ctx,
		cancel:      cancel,
		openMap:     make(map[uint64]*openFile),
		dirtyByPath: make(map[string]*openFile),
	}
	if cc.AttrTTL >= 0 {
		f.attrs = newAttrCache(cc.AttrTTL)
	}
	if cc.ReaddirTTL >= 0 {
		f.readdirs = newReaddirCache(cc.ReaddirTTL)
	}
	lc, err := NewLocalCache(cc.Local)
	if err != nil {
		cancel()
		return nil, err
	}
	f.local = lc
	if cc.Trigrep.Indexer != nil {
		f.trigrep = newTrigrepHandler(cc.Trigrep.Indexer)
	}
	return f, nil
}

// markDirty registers a write-FH's buffer as the canonical source for this path
// while the FH is open. Reads from other FHs fall through to this buffer.
func (f *AgentFuse) markDirty(path string, of *openFile) {
	f.dirtyMu.Lock()
	f.dirtyByPath[path] = of
	f.dirtyMu.Unlock()
}

// clearDirty unregisters a write-FH after its content has been persisted.
func (f *AgentFuse) clearDirty(path string, of *openFile) {
	f.dirtyMu.Lock()
	if f.dirtyByPath[path] == of {
		delete(f.dirtyByPath, path)
	}
	f.dirtyMu.Unlock()
}

// getDirty returns the live dirty buffer for a path, or nil.
func (f *AgentFuse) getDirty(path string) *openFile {
	f.dirtyMu.RLock()
	defer f.dirtyMu.RUnlock()
	return f.dirtyByPath[path]
}

// invalidateCaches drops any metadata caches for a path after a local mutation.
// Also invalidates the parent's readdir (add/remove of child changes listing).
func (f *AgentFuse) invalidateCaches(path string) {
	if f.attrs != nil {
		f.attrs.invalidate(path)
	}
	if f.readdirs != nil {
		f.readdirs.invalidate(path)
	}
}

// invalidatePrefix drops caches for path + every descendant. Used by Rename
// of a directory + recursive Delete.
func (f *AgentFuse) invalidatePrefix(path string) {
	if f.attrs != nil {
		f.attrs.invalidatePrefix(path)
		f.attrs.invalidate(path)
	}
	if f.readdirs != nil {
		f.readdirs.invalidatePrefix(path)
		f.readdirs.invalidate(path)
	}
}

// Shutdown cancels background contexts; call on unmount.
func (f *AgentFuse) Shutdown() {
	f.cancel()
}

// Prefetch pulls the contents of every path matching one of the provided
// glob patterns through the local cache. Intended for mount-startup priming
// of files that are read often but rarely written — `.git/objects/pack/*`
// is the canonical case (a single packfile read at first use can be tens of
// MB through Redis).
//
// The walk happens in a background goroutine; this function returns
// immediately. Errors are logged via the standard log package, not returned,
// because a prefetch failure must never block the mount.
func (f *AgentFuse) Prefetch(patterns []string) {
	if f.local == nil || len(patterns) == 0 {
		return
	}
	go func() {
		start := time.Now()
		matched, bytes, visited := 0, int64(0), 0
		walk(f.vfs, "/", func(node vfs.VirtualNode) {
			if node.IsDir {
				return
			}
			visited++
			if !matchesAnyPattern(node.Path, patterns) {
				return
			}
			raw, err := f.vfs.ReadFileRaw(f.bgCtx, node.Path)
			if err != nil {
				return
			}
			f.local.Put(node.Path, raw, node.ModTime)
			matched++
			bytes += int64(len(raw))
		})
		log.Printf("agentfs prefetch: %d/%d files matched, %.1f MB warmed in %s (patterns=%v)",
			matched, visited, float64(bytes)/(1024*1024), time.Since(start).Round(time.Millisecond), patterns)
	}()
}

// matchesAnyPattern reports whether path matches any of the given globs.
// We try four match strategies because operator-supplied patterns are
// inconsistent in the wild:
//  1. exact filepath.Match against the absolute path
//  2. against the path with the leading "/" stripped
//  3. against the basename (so "*.pack" matches anywhere in the tree)
//  4. substring match against the absolute path (so ".git/objects/pack"
//     matches /repo/.git/objects/pack/foo.pack at any depth)
//
// All four are cheap on the once-per-mount prefetch path.
func matchesAnyPattern(path string, patterns []string) bool {
	base := filepath.Base(path)
	rel := path
	if len(rel) > 1 && rel[0] == '/' {
		rel = rel[1:]
	}
	for _, pat := range patterns {
		if ok, _ := filepath.Match(pat, path); ok {
			return true
		}
		if ok, _ := filepath.Match(pat, rel); ok {
			return true
		}
		if ok, _ := filepath.Match(pat, base); ok {
			return true
		}
		// Containment fallback for substring patterns like ".git/objects/pack".
		if len(pat) > 0 && filepath.Ext(pat) == "" && stringContains(path, pat) {
			return true
		}
	}
	return false
}

func stringContains(haystack, needle string) bool {
	hl, nl := len(haystack), len(needle)
	if nl == 0 || nl > hl {
		return false
	}
	for i := 0; i <= hl-nl; i++ {
		if haystack[i:i+nl] == needle {
			return true
		}
	}
	return false
}

// walk visits every node in the VFS tree depth-first.
func walk(v *vfs.VirtualFS, root string, visit func(vfs.VirtualNode)) {
	nodes, err := v.Ls(root)
	if err != nil {
		return
	}
	for _, n := range nodes {
		visit(n)
		if n.IsDir {
			child := root
			if child == "/" {
				child = "/" + n.Name
			} else {
				child = child + "/" + n.Name
			}
			walk(v, child, visit)
		}
	}
}

// InvalidateRemote drops attr/dentry caches for a single ChangeEvent emitted
// by another pod. Called by the cross-pod ChangeWatcher after it has reloaded
// the in-memory PathTree. We invalidate:
//   - the affected path itself (its attrs may have changed),
//   - its parent directory's readdir listing (a child appeared/vanished),
//   - on rename, both old and new paths,
//   - on rmdir/recursive delete, every descendant via prefix invalidation.
//
// The function is safe to call from any goroutine.
func (f *AgentFuse) InvalidateRemote(ev vfs.ChangeEvent) {
	switch ev.Op {
	case "rmdir":
		f.invalidatePrefix(ev.Slug)
	case "rename":
		if ev.PrevSlug != "" {
			f.invalidatePrefix(ev.PrevSlug)
		}
		f.invalidatePrefix(ev.Slug)
	default:
		f.invalidateCaches(ev.Slug)
	}
}

// allocFH returns a fresh 64-bit file handle.
func (f *AgentFuse) allocFH() uint64 {
	return atomic.AddUint64(&f.nextFH, 1)
}

func (f *AgentFuse) putOpen(fh uint64, of *openFile) {
	f.mu.Lock()
	f.openMap[fh] = of
	f.mu.Unlock()
}

func (f *AgentFuse) getOpen(fh uint64) *openFile {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.openMap[fh]
}

func (f *AgentFuse) dropOpen(fh uint64) *openFile {
	f.mu.Lock()
	defer f.mu.Unlock()
	of := f.openMap[fh]
	delete(f.openMap, fh)
	return of
}

// nowTimespec returns a cgofuse Timespec for current UTC time.
func nowTimespec() fuselib.Timespec {
	return fuselib.NewTimespec(time.Now())
}
