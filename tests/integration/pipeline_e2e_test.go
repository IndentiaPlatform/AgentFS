//go:build integration
// +build integration

package integration

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/IndentiaPlatform/AgentFS/pkg/indexer"
	"github.com/IndentiaPlatform/AgentFS/pkg/vectorstore"
	"github.com/IndentiaPlatform/AgentFS/pkg/vfs"
)

// TestPipelineE2E exercises the full write-path without FUSE:
//
//	VirtualFS.Put  → RedisAdapter (HSET+chunks+XADD)  → Indexer  → mock Cortex HTTP.
//
// This proves the library-level pipeline is correct; the FUSE layer is only a POSIX adapter on top.
func TestPipelineE2E_WriteRoundTripsToCortex(t *testing.T) {
	// --- Fake Cortex ------------------------------------------------------
	var (
		mu       sync.Mutex
		received []map[string]interface{}
	)
	cortex := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var p map[string]interface{}
		_ = json.Unmarshal(body, &p)
		mu.Lock()
		received = append(received, p)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"ok":true}`))
	}))
	defer cortex.Close()

	// --- Redis + AgentFS adapter ---------------------------------------------
	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rc.Close()

	store, err := vectorstore.NewRedisAdapter(vectorstore.RedisConfig{
		Addr:           mr.Addr(),
		Dimension:      4,
		DisableFTIndex: true,
	})
	require.NoError(t, err)
	defer store.Close()

	require.NoError(t, store.UpsertPathTree(context.Background(), vfs.PathTree{
		Nodes: map[string]vfs.VirtualNode{"/": {Path: "/", Name: "/", IsDir: true}},
	}))

	fs := vfs.NewVirtualFS(store, nil, nil)
	require.NoError(t, fs.Init(context.Background()))

	// --- Indexer ----------------------------------------------------------
	ix, err := indexer.New(indexer.Config{
		Redis:     rc,
		CortexURL: cortex.URL,
		SpaceID:   "e2e-test",
		Debounce:  100 * time.Millisecond,
		BlockRead: 50 * time.Millisecond,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ix.Run(ctx)

	// --- The write --------------------------------------------------------
	writeCtx := context.Background()
	require.NoError(t, fs.Put(writeCtx, "/docs/auth.md", []byte("# OAuth\n\nTokens work like this."), 0o644, time.Now()))
	require.NoError(t, fs.Put(writeCtx, "/docs/api.md", []byte("## Endpoints\n\nGET /users"), 0o644, time.Now()))

	// --- Verify local reads first (synchronous) ---------------------------
	text, err := fs.Cat(writeCtx, "/docs/auth.md")
	require.NoError(t, err)
	assert.Contains(t, text, "OAuth")

	// --- Wait for async Cortex push --------------------------------------
	assert.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(received) == 2
	}, 3*time.Second, 50*time.Millisecond, "expected 2 pushed writes to Cortex")

	mu.Lock()
	defer mu.Unlock()
	titles := []string{received[0]["title"].(string), received[1]["title"].(string)}
	assert.ElementsMatch(t, []string{"/docs/auth.md", "/docs/api.md"}, titles)
}

// TestPipelineE2E_DebounceCoalesces verifies rapid writes to the same file collapse into one push.
func TestPipelineE2E_DebounceCoalesces(t *testing.T) {
	var (
		mu       sync.Mutex
		received []string
	)
	cortex := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var p map[string]interface{}
		_ = json.Unmarshal(body, &p)
		mu.Lock()
		received = append(received, p["content"].(string))
		mu.Unlock()
		w.Write([]byte(`{"ok":true}`))
	}))
	defer cortex.Close()

	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rc.Close()

	store, err := vectorstore.NewRedisAdapter(vectorstore.RedisConfig{
		Addr: mr.Addr(), Dimension: 4, DisableFTIndex: true,
	})
	require.NoError(t, err)
	defer store.Close()

	require.NoError(t, store.UpsertPathTree(context.Background(), vfs.PathTree{
		Nodes: map[string]vfs.VirtualNode{"/": {Path: "/", Name: "/", IsDir: true}},
	}))

	fs := vfs.NewVirtualFS(store, nil, nil)
	require.NoError(t, fs.Init(context.Background()))

	ix, err := indexer.New(indexer.Config{
		Redis:     rc,
		CortexURL: cortex.URL,
		SpaceID:   "e2e-debounce",
		Debounce:  150 * time.Millisecond,
		BlockRead: 50 * time.Millisecond,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ix.Run(ctx)

	// Rapid writes within the debounce window — only the last should be pushed.
	for i := 0; i < 5; i++ {
		v := []byte("version-" + string(rune('0'+i)))
		require.NoError(t, fs.Put(context.Background(), "/rapid.md", v, 0o644, time.Now()))
		time.Sleep(20 * time.Millisecond)
	}

	assert.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(received) == 1
	}, 3*time.Second, 50*time.Millisecond, "expected exactly 1 coalesced push after debounce")

	mu.Lock()
	assert.Equal(t, "version-4", received[0], "should have pushed only the latest value")
	mu.Unlock()
}
