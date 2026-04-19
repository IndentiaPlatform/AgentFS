//go:build integration
// +build integration

package vectorstore

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"gitlab.lvm.local/indentia/agentfs/pkg/vfs"
)

// These tests require a real Redis Stack instance (RediSearch loaded).
// Run with:
//   docker run --rm -d -p 6389:6379 redis/redis-stack-server:latest
//   go test -tags=integration -run TestRedisIntegration ./pkg/vectorstore/
//
// The address defaults to localhost:6389 but can be overridden via AGENTFS_TEST_REDIS_ADDR.

func testRedisAddr() string {
	if v := os.Getenv("AGENTFS_TEST_REDIS_ADDR"); v != "" {
		return v
	}
	return "localhost:6389"
}

func newIntegrationAdapter(t *testing.T, dim int) *RedisAdapter {
	t.Helper()
	a, err := NewRedisAdapter(RedisConfig{
		Addr:      testRedisAddr(),
		Dimension: dim,
		Timeout:   5 * time.Second,
	})
	if err != nil {
		t.Skipf("Redis Stack not available at %s: %v", testRedisAddr(), err)
	}
	require.True(t, a.hasFTIndex, "integration tests require RediSearch (Redis Stack), not vanilla Redis")

	t.Cleanup(func() {
		ctx := context.Background()
		// Drop the FT index + all agentfs:* keys to isolate tests.
		_ = a.rc.Do(ctx, "FT.DROPINDEX", redisIdxChunks).Err()
		iter := a.rc.Scan(ctx, 0, redisKeyPrefix+"*", 0).Iterator()
		var toDel []string
		for iter.Next(ctx) {
			toDel = append(toDel, iter.Val())
		}
		if len(toDel) > 0 {
			a.rc.Del(ctx, toDel...)
		}
		a.Close()
	})
	return a
}

func TestRedisIntegration_PathTreeRoundtrip(t *testing.T) {
	a := newIntegrationAdapter(t, 4)
	ctx := context.Background()

	tree := vfs.PathTree{
		Version: "v1",
		Nodes: map[string]vfs.VirtualNode{
			"/":       {Path: "/", Name: "/", IsDir: true},
			"/a.md":   {Path: "/a.md", Name: "a.md", Size: 10},
		},
	}
	require.NoError(t, a.UpsertPathTree(ctx, tree))

	got, err := a.GetPathTree(ctx)
	require.NoError(t, err)
	assert.Equal(t, tree.Version, got.Version)
	assert.Len(t, got.Nodes, 2)
}

func TestRedisIntegration_FTSearchText(t *testing.T) {
	a := newIntegrationAdapter(t, 4)
	ctx := context.Background()

	chunks := []vfs.Chunk{
		{ID: "1", PageSlug: "/docs/auth.md", ChunkIndex: 0, Text: "how to configure OAuth tokens", Embedding: []float32{1, 0, 0, 0}},
		{ID: "2", PageSlug: "/docs/auth.md", ChunkIndex: 1, Text: "api key alternative", Embedding: []float32{0, 1, 0, 0}},
		{ID: "3", PageSlug: "/blog/intro.md", ChunkIndex: 0, Text: "welcome to the OAuth blog", Embedding: []float32{0, 0, 1, 0}},
	}
	require.NoError(t, a.UpsertChunks(ctx, chunks))

	// RediSearch is eventually consistent but usually within a few ms. Small sleep.
	time.Sleep(100 * time.Millisecond)

	hits, err := a.SearchText(ctx, "OAuth", vfs.PathFilter{}, 10)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, len(hits), 2, "expect at least 2 OAuth hits across docs + blog")

	// Path prefix filter should narrow to docs only.
	hits, err = a.SearchText(ctx, "OAuth", vfs.PathFilter{PathPrefix: "/docs"}, 10)
	require.NoError(t, err)
	for _, h := range hits {
		assert.Contains(t, h.PageSlug, "/docs/")
	}
}

func TestRedisIntegration_FTSearchVector_HNSW_KNN(t *testing.T) {
	a := newIntegrationAdapter(t, 4)
	ctx := context.Background()

	chunks := []vfs.Chunk{
		{ID: "1", PageSlug: "/a.md", ChunkIndex: 0, Text: "alpha", Embedding: []float32{1, 0, 0, 0}},
		{ID: "2", PageSlug: "/b.md", ChunkIndex: 0, Text: "beta", Embedding: []float32{0, 1, 0, 0}},
		{ID: "3", PageSlug: "/c.md", ChunkIndex: 0, Text: "gamma", Embedding: []float32{0, 0, 1, 0}},
	}
	require.NoError(t, a.UpsertChunks(ctx, chunks))
	time.Sleep(100 * time.Millisecond)

	// Query vector closest to chunk 2 (beta).
	hits, err := a.SearchVector(ctx, []float32{0, 0.9, 0.1, 0}, vfs.PathFilter{}, 3)
	require.NoError(t, err)
	require.NotEmpty(t, hits)
	assert.Equal(t, "/b.md", hits[0].PageSlug, "nearest neighbor should be beta")
}

func TestRedisIntegration_FTSearchHybrid(t *testing.T) {
	a := newIntegrationAdapter(t, 4)
	ctx := context.Background()

	chunks := []vfs.Chunk{
		{ID: "1", PageSlug: "/a.md", ChunkIndex: 0, Text: "OAuth tokens", Embedding: []float32{1, 0, 0, 0}},
		{ID: "2", PageSlug: "/b.md", ChunkIndex: 0, Text: "OAuth flows", Embedding: []float32{0, 1, 0, 0}},
		{ID: "3", PageSlug: "/c.md", ChunkIndex: 0, Text: "not matching", Embedding: []float32{0, 0, 1, 0}},
	}
	require.NoError(t, a.UpsertChunks(ctx, chunks))
	time.Sleep(100 * time.Millisecond)

	// Pre-filter by text, then KNN ranks nearest to embedding [0,1,0,0].
	hits, err := a.SearchHybrid(ctx, []float32{0, 1, 0, 0}, "OAuth", vfs.PathFilter{}, 5)
	require.NoError(t, err)
	require.NotEmpty(t, hits)
	assert.Equal(t, "/b.md", hits[0].PageSlug)
	for _, h := range hits {
		assert.Contains(t, h.Text, "OAuth")
	}
}
