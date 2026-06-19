// Package indexer consumes agentfs change events and pushes them to Cortex.
//
// Flow:
//  1. XREADGROUP BLOCK 0 STREAMS agentfs:changes > — consumer-group read.
//  2. Per event: HGETALL agentfs:file:<slug> to load current content.
//  3. Debounce within a window per slug to coalesce rapid writes.
//  4. POST /api/ingest/corpus/text to Cortex.
//  5. XACK after 2xx; leave pending on network/5xx (retried by consumer semantics).
package indexer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/IndentiaPlatform/AgentFS/pkg/vfs"
)

// DefaultGroup is the consumer-group name Cortex-bound indexers use by default.
const DefaultGroup = "agentfs-cortex-indexer"

// Config tunes the Indexer.
type Config struct {
	Redis            *redis.Client // required
	CortexURL        string        // e.g. "http://localhost:7337"
	CortexAPIKey     string        // passed as Authorization: Bearer header
	CortexAPIKeyFile string        // optional file containing a Bearer token; wins over CortexAPIKey
	SpaceID          string        // Cortex knowledge-space to push into
	Group            string        // consumer group name (default DefaultGroup)
	Consumer         string        // consumer name (default hostname + pid)
	Debounce         time.Duration // coalesce window per slug (default 2s)
	BlockRead        time.Duration // XREADGROUP block (default 5s)
	HTTPClient       *http.Client  // optional — defaults to 30s timeout
	ChangesStream    string        // default "agentfs:changes"
	FileKeyPrefix    string        // default "agentfs:file:"
	ChunksSetPrefix  string        // default "agentfs:chunks:"
	ChunkKeyPrefix   string        // default "agentfs:chunk:"
}

// Indexer pulls events off the stream and pushes them to Cortex.
type Indexer struct {
	cfg Config

	mu      sync.Mutex
	pending map[string]*pendingChange // slug → latest change in flight window
}

// pendingChange tracks a coalesced write for a slug.
type pendingChange struct {
	slug   string
	op     string
	prev   string
	lastAt time.Time
	msgIDs []string // stream message IDs to ACK after successful push
}

// New creates an Indexer from Config.
func New(cfg Config) (*Indexer, error) {
	if cfg.Redis == nil {
		return nil, fmt.Errorf("indexer: Redis client required")
	}
	if cfg.CortexURL == "" {
		return nil, fmt.Errorf("indexer: CortexURL required")
	}
	if cfg.SpaceID == "" {
		return nil, fmt.Errorf("indexer: SpaceID required")
	}
	if cfg.Group == "" {
		cfg.Group = DefaultGroup
	}
	if cfg.Consumer == "" {
		cfg.Consumer = fmt.Sprintf("agentfs-indexer-%d", time.Now().UnixNano())
	}
	if cfg.Debounce == 0 {
		cfg.Debounce = 2 * time.Second
	}
	if cfg.BlockRead == 0 {
		cfg.BlockRead = 5 * time.Second
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 30 * time.Second}
	}
	if cfg.ChangesStream == "" {
		cfg.ChangesStream = "agentfs:changes"
	}
	if cfg.FileKeyPrefix == "" {
		cfg.FileKeyPrefix = "agentfs:file:"
	}
	if cfg.ChunksSetPrefix == "" {
		cfg.ChunksSetPrefix = "agentfs:chunks:"
	}
	if cfg.ChunkKeyPrefix == "" {
		cfg.ChunkKeyPrefix = "agentfs:chunk:"
	}
	return &Indexer{cfg: cfg, pending: make(map[string]*pendingChange)}, nil
}

// Run loops until ctx is cancelled, returning any unrecoverable error.
func (ix *Indexer) Run(ctx context.Context) error {
	if err := ix.ensureGroup(ctx); err != nil {
		return err
	}

	flush := time.NewTicker(ix.cfg.Debounce)
	defer flush.Stop()

	for {
		select {
		case <-ctx.Done():
			ix.flushAll(context.Background()) // best-effort on shutdown
			return ctx.Err()
		case <-flush.C:
			ix.flushReady(ctx)
		default:
		}

		msgs, err := ix.cfg.Redis.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    ix.cfg.Group,
			Consumer: ix.cfg.Consumer,
			Streams:  []string{ix.cfg.ChangesStream, ">"},
			Count:    64,
			Block:    ix.cfg.BlockRead,
		}).Result()
		if errors.Is(err, redis.Nil) || errors.Is(err, context.DeadlineExceeded) {
			continue
		}
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			log.Printf("XREADGROUP error: %v (retrying in 1s)", err)
			time.Sleep(1 * time.Second)
			continue
		}
		ix.ingestMsgs(msgs)
	}
}

func (ix *Indexer) ensureGroup(ctx context.Context) error {
	err := ix.cfg.Redis.XGroupCreateMkStream(ctx, ix.cfg.ChangesStream, ix.cfg.Group, "0").Err()
	if err != nil && err.Error() != "BUSYGROUP Consumer Group name already exists" {
		return fmt.Errorf("create consumer group: %w", err)
	}
	return nil
}

// ingestMsgs merges stream entries into the pending-window map.
func (ix *Indexer) ingestMsgs(msgs []redis.XStream) {
	ix.mu.Lock()
	defer ix.mu.Unlock()

	for _, stream := range msgs {
		for _, m := range stream.Messages {
			raw, _ := m.Values["event"].(string)
			if raw == "" {
				continue
			}
			var ev vfs.ChangeEvent
			if err := json.Unmarshal([]byte(raw), &ev); err != nil {
				log.Printf("bad event JSON in %s: %v", m.ID, err)
				_ = ix.cfg.Redis.XAck(context.Background(), ix.cfg.ChangesStream, ix.cfg.Group, m.ID).Err()
				continue
			}
			pc, ok := ix.pending[ev.Slug]
			if !ok {
				pc = &pendingChange{slug: ev.Slug, op: ev.Op, prev: ev.PrevSlug}
				ix.pending[ev.Slug] = pc
			}
			pc.op = ev.Op
			if ev.PrevSlug != "" {
				pc.prev = ev.PrevSlug
			}
			pc.lastAt = time.Now()
			pc.msgIDs = append(pc.msgIDs, m.ID)
		}
	}
}

// flushReady pushes pending entries whose debounce window has elapsed.
func (ix *Indexer) flushReady(ctx context.Context) {
	ix.mu.Lock()
	cutoff := time.Now().Add(-ix.cfg.Debounce)
	var ready []*pendingChange
	for slug, pc := range ix.pending {
		if pc.lastAt.Before(cutoff) {
			ready = append(ready, pc)
			delete(ix.pending, slug)
		}
	}
	ix.mu.Unlock()

	for _, pc := range ready {
		if err := ix.push(ctx, pc); err != nil {
			log.Printf("indexer push %s: %v (will retry on next event)", pc.slug, err)
			continue
		}
		ix.ack(ctx, pc.msgIDs)
	}
}

// flushAll synchronously flushes everything (used on Shutdown).
func (ix *Indexer) flushAll(ctx context.Context) {
	ix.mu.Lock()
	all := make([]*pendingChange, 0, len(ix.pending))
	for _, pc := range ix.pending {
		all = append(all, pc)
	}
	ix.pending = make(map[string]*pendingChange)
	ix.mu.Unlock()

	for _, pc := range all {
		if err := ix.push(ctx, pc); err == nil {
			ix.ack(ctx, pc.msgIDs)
		}
	}
}

// push POSTs one logical change to Cortex.
func (ix *Indexer) push(ctx context.Context, pc *pendingChange) error {
	switch pc.op {
	case "delete", "rmdir":
		// Cortex has no explicit deletion endpoint for corpus items; ignore for now.
		return nil
	case "mkdir":
		return nil // directory-only events aren't ingested
	}

	content, err := ix.fetchContent(ctx, pc.slug)
	if err != nil {
		return fmt.Errorf("fetch %s: %w", pc.slug, err)
	}
	if len(content) == 0 {
		return nil // empty file — nothing to index
	}

	body := map[string]interface{}{
		"space_id":       ix.cfg.SpaceID,
		"title":          pc.slug,
		"content":        string(content),
		"content_format": "markdown",
		"tags":           []string{"agentfs", pc.op},
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, "POST", ix.cfg.CortexURL+"/api/ingest/corpus/text", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if token := ix.cortexBearerToken(); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	resp, err := ix.cfg.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 500 {
		return fmt.Errorf("cortex 5xx: %s", resp.Status)
	}
	if resp.StatusCode >= 400 {
		// Poisoned event — drop but log.
		b, _ := io.ReadAll(resp.Body)
		log.Printf("cortex 4xx for %s: %s %s", pc.slug, resp.Status, string(b))
		return nil
	}
	return nil
}

func (ix *Indexer) cortexBearerToken() string {
	if ix.cfg.CortexAPIKeyFile != "" {
		raw, err := os.ReadFile(ix.cfg.CortexAPIKeyFile)
		if err == nil {
			if token := strings.TrimSpace(string(raw)); token != "" {
				return token
			}
		}
	}
	return strings.TrimSpace(ix.cfg.CortexAPIKey)
}

// fetchContent reads the file hash from Redis. Prefers the raw "content" blob
// when present (binaries); falls back to reassembling chunks for text files.
func (ix *Indexer) fetchContent(ctx context.Context, slug string) ([]byte, error) {
	m, err := ix.cfg.Redis.HGetAll(ctx, ix.cfg.FileKeyPrefix+slug).Result()
	if err != nil {
		return nil, err
	}
	if len(m) == 0 {
		return nil, nil
	}
	if v, ok := m["content"]; ok && v != "" {
		return []byte(v), nil
	}
	// Reassemble chunks in-order.
	return ix.reassembleChunks(ctx, slug)
}

func (ix *Indexer) reassembleChunks(ctx context.Context, slug string) ([]byte, error) {
	chunksSetKey := ix.cfg.ChunksSetPrefix + slug
	idxs, err := ix.cfg.Redis.SMembers(ctx, chunksSetKey).Result()
	if err != nil {
		return nil, err
	}
	if len(idxs) == 0 {
		return nil, nil
	}
	// Pipelined HGETs for text.
	pipe := ix.cfg.Redis.Pipeline()
	cmds := make([]*redis.StringCmd, 0, len(idxs))
	for _, i := range idxs {
		k := fmt.Sprintf("%s%s:%s", ix.cfg.ChunkKeyPrefix, slug, i)
		cmds = append(cmds, pipe.HGet(ctx, k, "text"))
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}

	type indexed struct {
		idx  int
		text string
	}
	var list []indexed
	for i, cmd := range cmds {
		s, err := cmd.Result()
		if err != nil {
			continue
		}
		n, _ := strconv.Atoi(idxs[i])
		list = append(list, indexed{idx: n, text: s})
	}
	sort.Slice(list, func(i, j int) bool { return list[i].idx < list[j].idx })

	var buf bytes.Buffer
	for _, e := range list {
		buf.WriteString(e.text)
	}
	return buf.Bytes(), nil
}

func (ix *Indexer) ack(ctx context.Context, ids []string) {
	if len(ids) == 0 {
		return
	}
	if err := ix.cfg.Redis.XAck(ctx, ix.cfg.ChangesStream, ix.cfg.Group, ids...).Err(); err != nil {
		log.Printf("XACK %d ids: %v", len(ids), err)
	}
}
