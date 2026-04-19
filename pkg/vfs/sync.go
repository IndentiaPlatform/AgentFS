package vfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// ReloadTree atomically replaces the in-memory PathTree with the latest
// version stored in the backing vector store. The fetch happens before the
// indexMu write-lock is acquired so reads (Stat, Ls) only block during the
// snapshot swap, not the network RTT.
//
// Concurrent local writes that complete BEFORE we acquire the lock are
// already persisted, so GetPathTree sees them. Concurrent local writes that
// arrive AFTER us simply overwrite our snapshot — both orderings preserve
// monotonic-write semantics.
func (fs *VirtualFS) ReloadTree(ctx context.Context) error {
	tree, err := fs.vectorStore.GetPathTree(ctx)
	if err != nil {
		return fmt.Errorf("ReloadTree: GetPathTree: %w", err)
	}
	fs.indexMu.Lock()
	fs.tree = tree
	fs.buildIndexes()
	fs.indexMu.Unlock()
	return nil
}

// ChangeWatcher tails the change stream and reloads the local PathTree when
// remote pods publish writes. Its purpose is cross-pod visibility: without
// this loop, a mount only sees its own mutations after Init().
//
// The reload strategy is "fetch the whole tree", debounced over a small
// window. PathTree is a single Redis key so this is cheap; it also avoids the
// complexity of replaying individual events (parent-dir bookkeeping, rename
// descendant rewrites). When trees grow past a few hundred KB an incremental
// strategy may be worth revisiting.
type ChangeWatcher struct {
	fs       *VirtualFS
	redis    *redis.Client
	stream   string
	group    string
	consumer string
	originID string
	debounce time.Duration

	// OnApplied is invoked once per remote ChangeEvent after a tree reload.
	// Mount uses it to invalidate FUSE attr/dentry caches for the affected
	// path. The callback runs on the watcher goroutine — keep it cheap.
	OnApplied func(ChangeEvent)

	pendingMu sync.Mutex
	pending   []ChangeEvent
	timer     *time.Timer
}

// ChangeWatcherConfig configures a ChangeWatcher.
type ChangeWatcherConfig struct {
	Stream    string        // e.g. "agentfs:changes"
	OriginID  string        // events with Origin == OriginID are skipped (self-writes)
	Group     string        // optional consumer group; defaults to "agentfs-mount-<originID>"
	Consumer  string        // optional consumer name; defaults to hostname-pid
	Debounce  time.Duration // coalesce reloads within this window; default 50ms
	OnApplied func(ChangeEvent)
}

// NewChangeWatcher constructs a watcher. Call Run to start the loop.
func NewChangeWatcher(fs *VirtualFS, rc *redis.Client, cfg ChangeWatcherConfig) *ChangeWatcher {
	if cfg.Group == "" {
		cfg.Group = "agentfs-mount-" + cfg.OriginID
	}
	if cfg.Consumer == "" {
		host, _ := os.Hostname()
		cfg.Consumer = fmt.Sprintf("%s-%d", host, os.Getpid())
	}
	if cfg.Debounce <= 0 {
		cfg.Debounce = 50 * time.Millisecond
	}
	return &ChangeWatcher{
		fs:        fs,
		redis:     rc,
		stream:    cfg.Stream,
		group:     cfg.Group,
		consumer:  cfg.Consumer,
		originID:  cfg.OriginID,
		debounce:  cfg.Debounce,
		OnApplied: cfg.OnApplied,
	}
}

// Run blocks until ctx is cancelled. It creates the consumer group at the
// stream tip ("$"), so events emitted before Init() loaded the PathTree are
// not redelivered. Errors are logged and the loop continues with backoff.
func (w *ChangeWatcher) Run(ctx context.Context) error {
	err := w.redis.XGroupCreateMkStream(ctx, w.stream, w.group, "$").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return fmt.Errorf("xgroup create: %w", err)
	}

	for {
		if ctx.Err() != nil {
			return nil
		}
		streams, err := w.redis.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    w.group,
			Consumer: w.consumer,
			Streams:  []string{w.stream, ">"},
			Block:    5 * time.Second,
			Count:    100,
		}).Result()
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			log.Printf("agentfs sync: xreadgroup: %v", err)
			time.Sleep(time.Second)
			continue
		}

		ackIDs := make([]string, 0)
		newRemote := false
		for _, s := range streams {
			for _, m := range s.Messages {
				ackIDs = append(ackIDs, m.ID)
				raw, _ := m.Values["event"].(string)
				if raw == "" {
					continue
				}
				var ev ChangeEvent
				if err := json.Unmarshal([]byte(raw), &ev); err != nil {
					continue
				}
				if ev.Origin != "" && ev.Origin == w.originID {
					continue // self-write already reflected locally
				}
				w.pendingMu.Lock()
				w.pending = append(w.pending, ev)
				w.pendingMu.Unlock()
				newRemote = true
			}
		}

		if len(ackIDs) > 0 {
			if err := w.redis.XAck(ctx, w.stream, w.group, ackIDs...).Err(); err != nil {
				log.Printf("agentfs sync: xack %d: %v", len(ackIDs), err)
			}
		}

		if newRemote {
			w.scheduleApply(ctx)
		}
	}
}

// scheduleApply (re)arms the debounce timer. Multiple events within the
// debounce window collapse into a single ReloadTree call.
func (w *ChangeWatcher) scheduleApply(ctx context.Context) {
	w.pendingMu.Lock()
	if w.timer != nil {
		w.timer.Stop()
	}
	w.timer = time.AfterFunc(w.debounce, func() { w.flush(ctx) })
	w.pendingMu.Unlock()
}

func (w *ChangeWatcher) flush(ctx context.Context) {
	w.pendingMu.Lock()
	events := w.pending
	w.pending = nil
	w.pendingMu.Unlock()

	if len(events) == 0 {
		return
	}
	if err := w.fs.ReloadTree(ctx); err != nil {
		log.Printf("agentfs sync: reload after %d events: %v", len(events), err)
		return
	}
	if w.OnApplied != nil {
		for _, ev := range events {
			w.OnApplied(ev)
		}
	}
}
