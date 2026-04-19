//go:build fuse
// +build fuse

// agentfs-mount mounts a AgentFS backed by Redis at the given mountpoint.
//
// Build:  go build -tags=fuse ./cmd/agentfs-mount
// Run:    agentfs-mount --config ~/.agentfs/config.yaml /mnt/agentfs
//
// Extra FUSE options can be passed after `--`, e.g.:
//
//	agentfs-mount /mnt/agentfs -- -o allow_other -o auto_unmount
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	fuselib "github.com/winfsp/cgofuse/fuse"

	"github.com/IndentiaPlatform/AgentFS/internal/config"
	"github.com/IndentiaPlatform/AgentFS/pkg/embedding"
	vkfuse "github.com/IndentiaPlatform/AgentFS/pkg/fuse"
	"github.com/IndentiaPlatform/AgentFS/pkg/trigrep"
	"github.com/IndentiaPlatform/AgentFS/pkg/vectorstore"
	"github.com/IndentiaPlatform/AgentFS/pkg/vfs"
)

// podOriginID returns a process-unique identifier stamped onto every
// outgoing ChangeEvent so the cross-pod sync watcher can skip self-writes.
func podOriginID() string {
	host, _ := os.Hostname()
	if host == "" {
		host = "agentfs"
	}
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(b[:]))
}

func main() {
	var (
		cfgPath = flag.String("config", "", "path to config.yaml (defaults to $AGENTFS_CONFIG or ~/.agentfs/config.yaml)")
	)
	flag.Parse()

	if flag.NArg() < 1 {
		fmt.Fprintln(os.Stderr, "usage: agentfs-mount [--config PATH] MOUNTPOINT [-- FUSE_OPTS]")
		os.Exit(2)
	}
	mountpoint := flag.Arg(0)
	fuseArgs := flag.Args()[1:]

	cfg, err := loadCfg(*cfgPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	embedder, err := embedding.NewFromConfig(cfg)
	if err != nil {
		log.Fatalf("embedding provider: %v", err)
	}

	store, err := vectorstore.NewFromConfig(cfg, embedder.Dimension())
	if err != nil {
		log.Fatalf("vector store: %v", err)
	}

	fs := vfs.NewVirtualFS(store, nil, embedder)
	originID := podOriginID()
	fs.SetOrigin(originID)
	if err := fs.Init(context.Background()); err != nil {
		log.Fatalf("VFS init: %v", err)
	}

	cacheCfg := vkfuse.CacheConfig{}
	if cfg.FUSE.CacheDir != "" {
		maxMB := cfg.FUSE.CacheMaxMB
		if maxMB <= 0 {
			maxMB = 2048
		}
		cacheCfg.Local = vkfuse.LocalCacheConfig{
			Dir:      cfg.FUSE.CacheDir,
			MaxBytes: int64(maxMB) << 20,
		}
	}

	// Optional trigrep warm-path indexer. Safe to skip if binary missing or
	// backend is not Redis — /.trigrep/ namespace just stays empty.
	var trigrepIdx *trigrep.Indexer
	if cfg.Trigrep.Enabled {
		ra, ok := store.(*vectorstore.RedisAdapter)
		switch {
		case !ok:
			log.Printf("trigrep: enabled but vectorstore is not redis — skipping")
		default:
			srcDir := cfg.Trigrep.SourceDir
			if srcDir == "" && cfg.FUSE.CacheDir != "" {
				srcDir = filepath.Join(cfg.FUSE.CacheDir, "trigrep-src")
			}
			if srcDir == "" {
				log.Printf("trigrep: no source_dir and no fuse.cache_dir — disabling")
			} else {
				wait := time.Duration(cfg.Trigrep.DebounceWaitMS) * time.Millisecond
				max := cfg.Trigrep.DebounceMaxEvents
				idx, err := trigrep.New(trigrep.IndexerConfig{
					Redis:         ra.Client(),
					ChangesStream: ra.ChangesStream(),
					KeyPrefix:     ra.KeyPrefix(),
					SourceDir:     srcDir,
					IndexBinary:   cfg.Trigrep.Binary,
					DebounceWait:  wait,
					DebounceMax:   max,
					VFS:           fs,
				})
				if err != nil {
					log.Printf("trigrep: disabled (%v)", err)
				} else {
					trigrepIdx = idx
					cacheCfg.Trigrep = vkfuse.TrigrepConfig{Indexer: idx}
				}
			}
		}
	}

	agentfs, err := vkfuse.NewWithCache(fs, cacheCfg)
	if err != nil {
		log.Fatalf("fuse init: %v", err)
	}
	defer agentfs.Shutdown()

	if trigrepIdx != nil {
		go func() {
			if err := trigrepIdx.Run(context.Background()); err != nil && err != context.Canceled {
				log.Printf("trigrep indexer exited: %v", err)
			}
		}()
	}

	// Background prefetch of frequently-read read-mostly files into the local
	// cache. The default if the user enabled CacheDir is to warm git pack files
	// — they account for the first-read latency on `git status` after mount.
	if cfg.FUSE.CacheDir != "" {
		patterns := cfg.FUSE.PrefetchGlobs
		if len(patterns) == 0 {
			// Default: every file git touches on a cold `git status` /
			// `git worktree add`. The pack files are the bulk of bytes;
			// HEAD/index/packed-refs are the latency-sensitive small ones.
			patterns = []string{
				"*.pack", "*.idx", "*.rev",
				".git/objects/pack",
				".git/HEAD", ".git/index", ".git/packed-refs", ".git/config",
			}
		}
		agentfs.Prefetch(patterns)
	}

	// Cross-pod sync: tail agentfs:changes, reload PathTree on remote events,
	// invalidate FUSE caches for the affected paths. Without this loop the
	// mount only sees its own writes.
	if ra, ok := store.(*vectorstore.RedisAdapter); ok {
		watcher := vfs.NewChangeWatcher(fs, ra.Client(), vfs.ChangeWatcherConfig{
			Stream:    ra.ChangesStream(),
			OriginID:  originID,
			OnApplied: agentfs.InvalidateRemote,
		})
		go func() {
			if err := watcher.Run(context.Background()); err != nil && err != context.Canceled {
				log.Printf("agentfs sync watcher exited: %v", err)
			}
		}()
		log.Printf("cross-pod sync active  origin=%s", originID)
	} else {
		log.Printf("cross-pod sync skipped — vectorstore is not redis")
	}

	host := fuselib.NewFileSystemHost(agentfs)
	host.SetCapReaddirPlus(true)

	// Kernel FUSE cache tuning. Two axes:
	//   - entry/attr_timeout: how long the kernel caches lookup + stat results.
	//     Raising these cuts FUSE round-trips for metadata-heavy ops (ls/find).
	//     entry_timeout=0 defends against a historical git-init race that we
	//     later fixed via trailing-slash normalisation; it's now safe to raise.
	//   - auto_cache: reuse the page cache for repeat reads of an unchanged
	//     file (mtime-based). Combined with the ext4 local cache, second read
	//     of a file often bypasses userspace entirely.
	attrTO := 1
	if cfg.FUSE.AttrTimeoutSec > 0 {
		attrTO = cfg.FUSE.AttrTimeoutSec
	}
	autoCache := true
	if cfg.FUSE.AutoCache != nil {
		autoCache = *cfg.FUSE.AutoCache
	}
	defaults := []string{
		"-o", fmt.Sprintf("entry_timeout=%d", attrTO),
		"-o", fmt.Sprintf("attr_timeout=%d", attrTO),
		"-o", "negative_timeout=0", // keep 0 to avoid stale ENOENT after mkdir
	}
	if autoCache {
		defaults = append(defaults, "-o", "auto_cache")
	}
	args := append(defaults, fuseArgs...)

	log.Printf("mounting AgentFS at %s  cache_dir=%q  FUSE opts: %v", mountpoint, cfg.FUSE.CacheDir, args)
	if !host.Mount(mountpoint, args) {
		log.Fatalf("mount failed")
	}
}

func loadCfg(p string) (*config.Config, error) {
	if p != "" {
		return config.Load(p)
	}
	return config.LoadDefault()
}
