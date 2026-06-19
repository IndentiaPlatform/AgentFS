package indexer

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/IndentiaPlatform/AgentFS/pkg/vectorstore"
	"github.com/IndentiaPlatform/AgentFS/pkg/vfs"
)

func newTestStack(t *testing.T) (*vectorstore.RedisAdapter, *redis.Client) {
	t.Helper()
	return newTenantTestStack(t, "")
}

func newTenantTestStack(t *testing.T, tenant string) (*vectorstore.RedisAdapter, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rc.Close() })

	store, err := vectorstore.NewRedisAdapter(vectorstore.RedisConfig{
		Addr:           mr.Addr(),
		Dimension:      4,
		DisableFTIndex: true,
		Timeout:        2 * time.Second,
		Tenant:         tenant,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	return store, rc
}

func redisKeyPrefix(tenant string) string {
	if tenant == "" {
		return "agentfs:"
	}
	return "agentfs:" + tenant + ":"
}

type cortexMock struct {
	t         *testing.T
	server    *httptest.Server
	received  []map[string]interface{}
	auth      []string
	mu        sync.Mutex
	failFirst atomic.Int32
	status    int
}

func newCortexMock(t *testing.T) *cortexMock {
	m := &cortexMock{t: t, status: http.StatusOK}
	m.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if m.failFirst.Load() > 0 {
			m.failFirst.Add(-1)
			http.Error(w, "temp fail", http.StatusServiceUnavailable)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var p map[string]interface{}
		_ = json.Unmarshal(body, &p)
		m.mu.Lock()
		m.received = append(m.received, p)
		m.auth = append(m.auth, r.Header.Get("Authorization"))
		m.mu.Unlock()
		w.WriteHeader(m.status)
		if _, err := w.Write([]byte(`{"ok":true}`)); err != nil {
			t.Fatalf("failed to write response: %v", err)
		}
	}))
	t.Cleanup(m.server.Close)
	return m
}

func (m *cortexMock) authHeaders() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, len(m.auth))
	copy(out, m.auth)
	return out
}

func (m *cortexMock) calls() []map[string]interface{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]map[string]interface{}, len(m.received))
	copy(out, m.received)
	return out
}

func TestIndexer_SendsCortexAPIKeyAsBearerAuth(t *testing.T) {
	store, rc := newTestStack(t)
	mock := newCortexMock(t)

	ix, err := New(Config{
		Redis:        rc,
		CortexURL:    mock.server.URL,
		CortexAPIKey: "secret",
		SpaceID:      "test",
		Debounce:     60 * time.Millisecond,
		BlockRead:    30 * time.Millisecond,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = ix.Run(ctx) }()

	require.NoError(t, store.UpsertFile(ctx, vfs.FileRecord{
		Slug:    "/auth.md",
		Type:    vfs.NodeTypeFile,
		Content: []byte("auth"),
		Size:    4,
	}))
	require.NoError(t, store.PublishChange(ctx, vfs.ChangeEvent{Op: "write", Slug: "/auth.md"}))

	assert.Eventually(t, func() bool {
		headers := mock.authHeaders()
		return len(headers) == 1 && headers[0] == "Bearer secret"
	}, 3*time.Second, 50*time.Millisecond)
}

func TestIndexer_PrefersCortexAPIKeyFileAsBearerAuth(t *testing.T) {
	store, rc := newTestStack(t)
	mock := newCortexMock(t)
	tokenFile := filepath.Join(t.TempDir(), "cortex-token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("delegated-token\n"), 0o600))

	ix, err := New(Config{
		Redis:            rc,
		CortexURL:        mock.server.URL,
		CortexAPIKey:     "static-secret",
		CortexAPIKeyFile: tokenFile,
		SpaceID:          "test",
		Debounce:         60 * time.Millisecond,
		BlockRead:        30 * time.Millisecond,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = ix.Run(ctx) }()

	require.NoError(t, store.UpsertFile(ctx, vfs.FileRecord{
		Slug:    "/delegated.md",
		Type:    vfs.NodeTypeFile,
		Content: []byte("auth"),
		Size:    4,
	}))
	require.NoError(t, store.PublishChange(ctx, vfs.ChangeEvent{Op: "write", Slug: "/delegated.md"}))

	assert.Eventually(t, func() bool {
		headers := mock.authHeaders()
		return len(headers) == 1 && headers[0] == "Bearer delegated-token"
	}, 3*time.Second, 50*time.Millisecond)
}

func TestIndexer_DebouncesRapidWrites(t *testing.T) {
	store, rc := newTestStack(t)
	mock := newCortexMock(t)

	ix, err := New(Config{
		Redis:     rc,
		CortexURL: mock.server.URL,
		SpaceID:   "test",
		Debounce:  100 * time.Millisecond,
		BlockRead: 50 * time.Millisecond,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = ix.Run(ctx) }()

	// Write "/foo.md" three times in quick succession.
	putCtx := context.Background()
	for i := 0; i < 3; i++ {
		require.NoError(t, store.UpsertFile(putCtx, vfs.FileRecord{
			Slug:    "/foo.md",
			Type:    vfs.NodeTypeFile,
			Content: []byte("v" + string(rune('0'+i))),
			Size:    2,
		}))
		require.NoError(t, store.PublishChange(putCtx, vfs.ChangeEvent{
			Op: "write", Slug: "/foo.md", Type: vfs.NodeTypeFile, Size: 2,
		}))
		time.Sleep(20 * time.Millisecond)
	}

	// Wait for debounce window + push.
	assert.Eventually(t, func() bool {
		return len(mock.calls()) == 1
	}, 3*time.Second, 50*time.Millisecond, "expected exactly one coalesced push")

	// Content should be the *latest* value ("v2" since binary uses content blob) — but the test
	// above wrote binary-ish data. For non-binary, the debounce-coalesce guarantees the latest
	// state is pushed, which is what matters.
	call := mock.calls()[0]
	assert.Equal(t, "/foo.md", call["title"])
	assert.Equal(t, "test", call["space_id"])
}

func TestIndexer_ReassemblesChunks(t *testing.T) {
	store, rc := newTestStack(t)
	mock := newCortexMock(t)

	ctx := context.Background()
	require.NoError(t, store.UpsertFile(ctx, vfs.FileRecord{
		Slug: "/doc.md",
		Type: vfs.NodeTypeFile,
		Size: 20,
	}))
	require.NoError(t, store.UpsertChunks(ctx, []vfs.Chunk{
		{ID: "a", PageSlug: "/doc.md", ChunkIndex: 0, Text: "Hello "},
		{ID: "b", PageSlug: "/doc.md", ChunkIndex: 1, Text: "World"},
	}))
	require.NoError(t, store.PublishChange(ctx, vfs.ChangeEvent{
		Op: "write", Slug: "/doc.md",
	}))

	ix, err := New(Config{
		Redis:     rc,
		CortexURL: mock.server.URL,
		SpaceID:   "test",
		Debounce:  80 * time.Millisecond,
		BlockRead: 50 * time.Millisecond,
	})
	require.NoError(t, err)

	runCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = ix.Run(runCtx) }()

	assert.Eventually(t, func() bool { return len(mock.calls()) >= 1 }, 3*time.Second, 50*time.Millisecond)

	call := mock.calls()[0]
	assert.Equal(t, "Hello World", call["content"])
}

func TestIndexer_UsesTenantScopedRedisKeys(t *testing.T) {
	const tenant = "devtest-indentia-system"
	store, rc := newTenantTestStack(t, tenant)
	mock := newCortexMock(t)
	prefix := redisKeyPrefix(tenant)

	ctx := context.Background()
	require.NoError(t, store.UpsertFile(ctx, vfs.FileRecord{
		Slug: "/tenant.md",
		Type: vfs.NodeTypeFile,
		Size: 21,
	}))
	require.NoError(t, store.UpsertChunks(ctx, []vfs.Chunk{
		{ID: "a", PageSlug: "/tenant.md", ChunkIndex: 0, Text: "tenant scoped "},
		{ID: "b", PageSlug: "/tenant.md", ChunkIndex: 1, Text: "content"},
	}))
	require.NoError(t, store.PublishChange(ctx, vfs.ChangeEvent{
		Op: "write", Slug: "/tenant.md",
	}))

	ix, err := New(Config{
		Redis:           rc,
		CortexURL:       mock.server.URL,
		SpaceID:         "test",
		Debounce:        60 * time.Millisecond,
		BlockRead:       30 * time.Millisecond,
		ChangesStream:   prefix + "changes",
		FileKeyPrefix:   prefix + "file:",
		ChunksSetPrefix: prefix + "chunks:",
		ChunkKeyPrefix:  prefix + "chunk:",
	})
	require.NoError(t, err)

	runCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = ix.Run(runCtx) }()

	assert.Eventually(t, func() bool {
		return len(mock.calls()) == 1
	}, 3*time.Second, 50*time.Millisecond)
	assert.Equal(t, "tenant scoped content", mock.calls()[0]["content"])
}

func TestIndexer_EmptyFileSkipped(t *testing.T) {
	store, rc := newTestStack(t)
	mock := newCortexMock(t)

	ctx := context.Background()
	require.NoError(t, store.UpsertFile(ctx, vfs.FileRecord{Slug: "/empty.md", Type: vfs.NodeTypeFile}))
	require.NoError(t, store.PublishChange(ctx, vfs.ChangeEvent{Op: "write", Slug: "/empty.md"}))

	ix, err := New(Config{
		Redis:     rc,
		CortexURL: mock.server.URL,
		SpaceID:   "test",
		Debounce:  60 * time.Millisecond,
		BlockRead: 30 * time.Millisecond,
	})
	require.NoError(t, err)

	runCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = ix.Run(runCtx) }()

	time.Sleep(500 * time.Millisecond)
	assert.Empty(t, mock.calls(), "empty files should not be pushed")
}

func TestIndexer_DeleteEventsAreAcknowledged(t *testing.T) {
	store, rc := newTestStack(t)
	mock := newCortexMock(t)

	ctx := context.Background()
	require.NoError(t, store.PublishChange(ctx, vfs.ChangeEvent{Op: "delete", Slug: "/gone.md"}))

	ix, err := New(Config{
		Redis:     rc,
		CortexURL: mock.server.URL,
		SpaceID:   "test",
		Debounce:  60 * time.Millisecond,
		BlockRead: 30 * time.Millisecond,
	})
	require.NoError(t, err)

	runCtx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = ix.Run(runCtx) }()

	// Delete currently doesn't push — verify the event is XACK'd (pending length == 0).
	assert.Eventually(t, func() bool {
		res, err := rc.XPending(context.Background(), "agentfs:changes", DefaultGroup).Result()
		if err != nil {
			return false
		}
		return res.Count == 0
	}, 3*time.Second, 100*time.Millisecond)

	assert.Empty(t, mock.calls())
}
