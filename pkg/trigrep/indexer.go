// Package trigrep is the warm-path lexical index for AgentFS. It materialises
// file content from Redis into a local scratch tree and shells out to the
// `trigrep` CLI (https://github.com/Xe/trigrep style) to build + query a
// trigram index. Designed to run as a goroutine inside agentfs-mount.
//
// Flow:
//   1. Cold start — walk PathTree, HGETALL each file, write to SourceDir.
//   2. Run `trigrep index <SourceDir>` once.
//   3. Enter event loop — XREADGROUP on agentfs:changes.
//   4. For each event: materialise/delete the file on disk, buffer a pending
//      rebuild. When debounce window elapses or buffer cap hits, rebuild.
//
// The indexer never mutates Redis. Crash-safe via consumer-group: un-ACKed
// events are re-delivered on restart.
package trigrep

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"gitlab.lvm.local/indentia/agentfs/pkg/vfs"
)

// IndexerConfig drives an Indexer.
type IndexerConfig struct {
	Redis         *redis.Client // required
	ChangesStream string        // e.g. "agentfs:changes"
	KeyPrefix     string        // e.g. "agentfs:" — used to compute file keys
	SourceDir     string        // where we mirror Redis content for trigrep to index
	IndexBinary   string        // path to trigrep CLI (default: lookup "trigrep" in PATH)
	DebounceWait  time.Duration // flush when quiet this long (default 5s)
	DebounceMax   int           // or when this many events buffered (default 500)
	Group         string        // consumer group (default "agentfs-trigrep-indexer")
	Consumer      string        // consumer id (default hostname+pid)

	// VFS is used during cold start to enumerate the initial corpus. Optional —
	// when nil we only react to change-stream events going forward.
	VFS *vfs.VirtualFS
}

// DefaultGroup is the Redis consumer group name for trigrep indexers. Pods may
// run independent indexers by setting a unique Group per pod (each gets the
// full stream replayed).
const DefaultGroup = "agentfs-trigrep-indexer"

// Indexer owns the scratch mirror and rebuild loop.
type Indexer struct {
	cfg IndexerConfig

	mu        sync.RWMutex
	ready     bool      // true once the first full index has been built
	lastBuild time.Time // set on each successful rebuild
	pending   int       // events buffered since last build
	dirtySig  chan struct{}

	// indexSrc is SourceDir — also the root trigrep operates on.
	indexSrc string

	// rebuildListeners are notified after each successful rebuild; used by
	// the FUSE trigrep handler to invalidate its result cache.
	listenersMu sync.Mutex
	listeners   []chan struct{}

	// dirCache memoises directories already created by applyEvent so a burst
	// of writes into the same dir doesn't re-issue MkdirAll per event.
	dirCacheMu sync.Mutex
	dirCache   map[string]struct{}
}

// New validates the config and returns an Indexer ready to Run.
func New(cfg IndexerConfig) (*Indexer, error) {
	if cfg.Redis == nil {
		return nil, errors.New("trigrep indexer: Redis client required")
	}
	if cfg.ChangesStream == "" {
		return nil, errors.New("trigrep indexer: ChangesStream required")
	}
	if cfg.KeyPrefix == "" {
		cfg.KeyPrefix = "agentfs:"
	}
	if cfg.SourceDir == "" {
		return nil, errors.New("trigrep indexer: SourceDir required")
	}
	if cfg.IndexBinary == "" {
		p, err := exec.LookPath("trigrep")
		if err != nil {
			log.Printf("trigrep: binary not found in PATH — /.trigrep namespace will be empty. Install trigrep or set trigrep.binary.")
			return nil, fmt.Errorf("trigrep binary not found: %w", err)
		}
		cfg.IndexBinary = p
	}
	if cfg.DebounceWait <= 0 {
		cfg.DebounceWait = 5 * time.Second
	}
	if cfg.DebounceMax <= 0 {
		cfg.DebounceMax = 500
	}
	if cfg.Group == "" {
		cfg.Group = DefaultGroup
	}
	if cfg.Consumer == "" {
		host, _ := os.Hostname()
		cfg.Consumer = fmt.Sprintf("%s-%d", host, os.Getpid())
	}
	if err := os.MkdirAll(cfg.SourceDir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir SourceDir: %w", err)
	}
	return &Indexer{
		cfg:      cfg,
		indexSrc: cfg.SourceDir,
		dirtySig: make(chan struct{}, 1),
		dirCache: make(map[string]struct{}, 256),
	}, nil
}

// ensureDir runs MkdirAll once per directory and memoises the result so a
// burst of writes into the same directory doesn't re-syscall. The cache is
// per-indexer; we reset it when it grows past 4096 entries (the scratch tree
// is bounded — this is a soft cap to avoid unbounded growth on long-lived pods).
func (i *Indexer) ensureDir(dir string) error {
	i.dirCacheMu.Lock()
	if _, ok := i.dirCache[dir]; ok {
		i.dirCacheMu.Unlock()
		return nil
	}
	i.dirCacheMu.Unlock()

	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}

	i.dirCacheMu.Lock()
	if len(i.dirCache) >= 4096 {
		i.dirCache = make(map[string]struct{}, 256)
	}
	i.dirCache[dir] = struct{}{}
	i.dirCacheMu.Unlock()
	return nil
}

// SourceDir returns the directory trigrep operates on (handy for the FUSE layer).
func (i *Indexer) SourceDir() string { return i.indexSrc }

// Binary returns the resolved path to the trigrep CLI.
func (i *Indexer) Binary() string { return i.cfg.IndexBinary }

// Ready reports whether at least one index has been built.
func (i *Indexer) Ready() bool {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.ready
}

// OnRebuild registers a listener notified after every successful rebuild.
// The channel is closed when the indexer shuts down.
func (i *Indexer) OnRebuild() <-chan struct{} {
	ch := make(chan struct{}, 8)
	i.listenersMu.Lock()
	i.listeners = append(i.listeners, ch)
	i.listenersMu.Unlock()
	return ch
}

// Run is the main event loop. Blocks until ctx is cancelled.
func (i *Indexer) Run(ctx context.Context) error {
	if err := i.ensureGroup(ctx); err != nil {
		return fmt.Errorf("ensure consumer group: %w", err)
	}

	if err := i.coldStart(ctx); err != nil {
		log.Printf("trigrep: cold-start failed (%v) — continuing with stream-only updates", err)
	}

	// Rebuild scheduler.
	go i.rebuildLoop(ctx)

	// Stream consumer.
	return i.streamLoop(ctx)
}

func (i *Indexer) ensureGroup(ctx context.Context) error {
	err := i.cfg.Redis.XGroupCreateMkStream(ctx, i.cfg.ChangesStream, i.cfg.Group, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

// coldStart walks the VFS PathTree (when available) and materialises every
// file into SourceDir, then builds the first index. When VFS is nil we simply
// build whatever already exists in SourceDir.
func (i *Indexer) coldStart(ctx context.Context) error {
	if i.cfg.VFS != nil {
		if err := i.materialiseAll(ctx); err != nil {
			return err
		}
	}
	if err := i.runTrigrepIndex(ctx); err != nil {
		return err
	}
	i.mu.Lock()
	i.ready = true
	i.lastBuild = time.Now()
	i.mu.Unlock()
	i.notifyListeners()
	log.Printf("trigrep: cold start complete, indexed %s", i.indexSrc)
	return nil
}

// materialiseAll walks every VFS node and writes content to scratch.
func (i *Indexer) materialiseAll(ctx context.Context) error {
	// Use the public VFS Ls+Cat API. For large trees this is O(N) with N
	// sequential Cat calls — acceptable for cold start.
	return i.walk(ctx, "/")
}

func (i *Indexer) walk(ctx context.Context, dir string) error {
	nodes, err := i.cfg.VFS.Ls(dir)
	if err != nil {
		return nil // empty / missing dir
	}
	for _, n := range nodes {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		full := joinPath(dir, n.Name)
		if n.IsDir {
			if err := os.MkdirAll(i.scratchPath(full), 0o755); err != nil {
				return err
			}
			if err := i.walk(ctx, full); err != nil {
				return err
			}
			continue
		}
		if err := i.materialiseFile(ctx, full); err != nil {
			log.Printf("trigrep: materialise %s: %v", full, err)
		}
	}
	return nil
}

func (i *Indexer) materialiseFile(ctx context.Context, path string) error {
	// Prefer ReadFileRaw so we get byte-exact content including binaries.
	raw, err := i.cfg.VFS.ReadFileRaw(ctx, path)
	if err != nil {
		return err
	}
	dst := i.scratchPath(path)
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	return os.WriteFile(dst, raw, 0o644)
}

// streamLoop reads from the change-stream and drives materialisation + rebuilds.
func (i *Indexer) streamLoop(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		msgs, err := i.cfg.Redis.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    i.cfg.Group,
			Consumer: i.cfg.Consumer,
			Streams:  []string{i.cfg.ChangesStream, ">"},
			Count:    int64(i.cfg.DebounceMax),
			Block:    1 * time.Second,
		}).Result()
		if errors.Is(err, redis.Nil) || errors.Is(err, context.DeadlineExceeded) {
			continue
		}
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			log.Printf("trigrep: XREADGROUP: %v", err)
			time.Sleep(1 * time.Second)
			continue
		}

		ids := i.processMessages(ctx, msgs)
		if len(ids) > 0 {
			// ACK now — we've mutated scratch-dir atomically.
			// The rebuild loop will coalesce and run trigrep later.
			if err := i.cfg.Redis.XAck(ctx, i.cfg.ChangesStream, i.cfg.Group, ids...).Err(); err != nil {
				log.Printf("trigrep: XACK %d: %v", len(ids), err)
			}
			i.signalDirty(len(ids))
		}
	}
}

// processMessages applies each event to the scratch dir. Returns the IDs to ACK.
func (i *Indexer) processMessages(ctx context.Context, streams []redis.XStream) []string {
	var ids []string
	var ev vfs.ChangeEvent
	for _, s := range streams {
		for _, m := range s.Messages {
			raw, _ := m.Values["event"].(string)
			if raw == "" {
				ids = append(ids, m.ID)
				continue
			}
			ev = vfs.ChangeEvent{}
			if err := json.Unmarshal([]byte(raw), &ev); err != nil {
				log.Printf("trigrep: bad event JSON: %v", err)
				ids = append(ids, m.ID)
				continue
			}
			i.applyEvent(ctx, ev)
			ids = append(ids, m.ID)
		}
	}
	return ids
}

func (i *Indexer) applyEvent(ctx context.Context, ev vfs.ChangeEvent) {
	scratch := i.scratchPath(ev.Slug)
	switch ev.Op {
	case "write":
		content, err := i.loadContent(ctx, ev.Slug)
		if err != nil {
			log.Printf("trigrep: load %s: %v", ev.Slug, err)
			return
		}
		if err := i.ensureDir(filepath.Dir(scratch)); err != nil {
			log.Printf("trigrep: mkdir parent %s: %v", scratch, err)
			return
		}
		if err := os.WriteFile(scratch, content, 0o644); err != nil {
			log.Printf("trigrep: write %s: %v", scratch, err)
		}
	case "delete":
		_ = os.Remove(scratch)
	case "rename":
		prev := i.scratchPath(ev.PrevSlug)
		if prev != "" {
			if err := i.ensureDir(filepath.Dir(scratch)); err == nil {
				_ = os.Rename(prev, scratch)
			}
		}
	case "mkdir":
		_ = i.ensureDir(scratch)
	case "rmdir":
		_ = os.RemoveAll(scratch)
		i.dirCacheMu.Lock()
		delete(i.dirCache, scratch)
		i.dirCacheMu.Unlock()
	}
}

// loadContent pulls the current bytes for a slug from Redis. We prefer the
// agentfs:file:<slug>.content field (byte-exact blob for new-style writes)
// and fall back to reassembled chunks for legacy records.
func (i *Indexer) loadContent(ctx context.Context, slug string) ([]byte, error) {
	fkey := i.cfg.KeyPrefix + "file:" + slug
	fields, err := i.cfg.Redis.HGetAll(ctx, fkey).Result()
	if err != nil {
		return nil, err
	}
	if v, ok := fields["content"]; ok && v != "" {
		return []byte(v), nil
	}
	// Fallback: reassemble chunks.
	setKey := i.cfg.KeyPrefix + "chunks:" + slug
	idxs, err := i.cfg.Redis.SMembers(ctx, setKey).Result()
	if err != nil || len(idxs) == 0 {
		return nil, err
	}
	pipe := i.cfg.Redis.Pipeline()
	cmds := make(map[string]*redis.StringCmd, len(idxs))
	for _, idx := range idxs {
		chunkKey := fmt.Sprintf("%schunk:%s:%s", i.cfg.KeyPrefix, slug, idx)
		cmds[idx] = pipe.HGet(ctx, chunkKey, "text")
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	var buf bytes.Buffer
	for _, idx := range idxs {
		if t, err := cmds[idx].Result(); err == nil {
			buf.WriteString(t)
		}
	}
	return buf.Bytes(), nil
}

// rebuildLoop debounces rebuilds. Wakes on dirtySig, sleeps DebounceWait
// since the last signal, or force-flushes once pending exceeds DebounceMax.
func (i *Indexer) rebuildLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			i.closeListeners()
			return
		case <-i.dirtySig:
		}

		quietUntil := time.After(i.cfg.DebounceWait)
	wait:
		for {
			select {
			case <-ctx.Done():
				i.closeListeners()
				return
			case <-i.dirtySig:
				// More events arrived; check whether we need to force-flush.
				i.mu.RLock()
				p := i.pending
				i.mu.RUnlock()
				if p >= i.cfg.DebounceMax {
					break wait
				}
				quietUntil = time.After(i.cfg.DebounceWait)
			case <-quietUntil:
				break wait
			}
		}

		if err := i.runTrigrepIndex(ctx); err != nil {
			log.Printf("trigrep: rebuild failed: %v", err)
			continue
		}
		i.mu.Lock()
		i.ready = true
		i.lastBuild = time.Now()
		i.pending = 0
		i.mu.Unlock()
		i.notifyListeners()
	}
}

func (i *Indexer) signalDirty(n int) {
	i.mu.Lock()
	i.pending += n
	i.mu.Unlock()
	select {
	case i.dirtySig <- struct{}{}:
	default:
	}
}

func (i *Indexer) runTrigrepIndex(ctx context.Context) error {
	// `trigrep index <dir> --force`
	cmd := exec.CommandContext(ctx, i.cfg.IndexBinary, "index", i.indexSrc, "--force")
	cmd.Stdout = nil
	cmd.Stderr = nil
	return cmd.Run()
}

func (i *Indexer) notifyListeners() {
	i.listenersMu.Lock()
	for _, ch := range i.listeners {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	i.listenersMu.Unlock()
}

func (i *Indexer) closeListeners() {
	i.listenersMu.Lock()
	for _, ch := range i.listeners {
		close(ch)
	}
	i.listeners = nil
	i.listenersMu.Unlock()
}

// scratchPath maps a VFS slug ("/foo/bar") to the on-disk mirror.
func (i *Indexer) scratchPath(slug string) string {
	clean := strings.TrimPrefix(slug, "/")
	if clean == "" {
		return i.indexSrc
	}
	return filepath.Join(i.indexSrc, clean)
}

func joinPath(a, b string) string {
	if a == "/" {
		return "/" + b
	}
	return a + "/" + b
}
