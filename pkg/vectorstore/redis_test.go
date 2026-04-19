package vectorstore

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/IndentiaPlatform/AgentFS/pkg/vfs"
)

func newMiniRedisAdapter(t *testing.T) (*RedisAdapter, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	a, err := NewRedisAdapter(RedisConfig{
		Addr:           mr.Addr(),
		Dimension:      4,
		DisableFTIndex: true, // miniredis has no RediSearch
		Timeout:        2 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = a.Close() })
	return a, mr
}

func TestRedisAdapter_PathTree_Roundtrip(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	ctx := context.Background()

	tree := vfs.PathTree{
		Version: "v1",
		Nodes: map[string]vfs.VirtualNode{
			"/":       {Path: "/", Name: "/", IsDir: true},
			"/a":      {Path: "/a", Name: "a", IsDir: true},
			"/a/x.md": {Path: "/a/x.md", Name: "x.md", Size: 42},
		},
		Metadata: map[string]string{"embedding_model": "test-model"},
	}

	require.NoError(t, a.UpsertPathTree(ctx, tree))

	got, err := a.GetPathTree(ctx)
	require.NoError(t, err)
	assert.Equal(t, tree.Version, got.Version)
	assert.Equal(t, tree.Metadata, got.Metadata)
	assert.Len(t, got.Nodes, 3)
	assert.Equal(t, int64(42), got.Nodes["/a/x.md"].Size)
}

func TestRedisAdapter_PathTree_MissingReturnsError(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	_, err := a.GetPathTree(context.Background())
	require.Error(t, err)
}

func TestRedisAdapter_Chunks_Roundtrip(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	ctx := context.Background()

	chunks := []vfs.Chunk{
		{ID: "a:0", PageSlug: "/a.md", ChunkIndex: 0, Text: "hello world", Embedding: []float32{1, 0, 0, 0}},
		{ID: "a:1", PageSlug: "/a.md", ChunkIndex: 1, Text: "second chunk", Embedding: []float32{0, 1, 0, 0}, Metadata: map[string]string{"k": "v"}},
		{ID: "b:0", PageSlug: "/b.md", ChunkIndex: 0, Text: "other file"},
	}
	require.NoError(t, a.UpsertChunks(ctx, chunks))

	got, err := a.GetChunksByPage(ctx, "/a.md")
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, 0, got[0].ChunkIndex)
	assert.Equal(t, "hello world", got[0].Text)
	assert.Equal(t, []float32{1, 0, 0, 0}, got[0].Embedding)
	assert.Equal(t, 1, got[1].ChunkIndex)
	assert.Equal(t, "v", got[1].Metadata["k"])
}

func TestRedisAdapter_Chunks_DeleteByPage(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	ctx := context.Background()

	chunks := []vfs.Chunk{
		{ID: "a:0", PageSlug: "/a.md", ChunkIndex: 0, Text: "alpha"},
		{ID: "a:1", PageSlug: "/a.md", ChunkIndex: 1, Text: "beta"},
		{ID: "b:0", PageSlug: "/b.md", ChunkIndex: 0, Text: "gamma"},
	}
	require.NoError(t, a.UpsertChunks(ctx, chunks))

	require.NoError(t, a.DeleteChunksByPage(ctx, "/a.md"))

	got, err := a.GetChunksByPage(ctx, "/a.md")
	require.NoError(t, err)
	assert.Empty(t, got)

	remain, err := a.GetChunksByPage(ctx, "/b.md")
	require.NoError(t, err)
	require.Len(t, remain, 1)
	assert.Equal(t, "gamma", remain[0].Text)
}

func TestRedisAdapter_Chunks_EmptyUpsertNoop(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	require.NoError(t, a.UpsertChunks(context.Background(), nil))
}

func TestRedisAdapter_Chunks_MissingSlugReturnsNil(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	got, err := a.GetChunksByPage(context.Background(), "/nope.md")
	require.NoError(t, err)
	assert.Empty(t, got)
}

func TestRedisAdapter_LazyPointer_Roundtrip(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	ctx := context.Background()

	require.NoError(t, a.UpsertLazyPointer(ctx, vfs.LazyPointer{
		PageSlug:    "/big.bin",
		ExternalURL: "s3://bucket/big.bin",
		Size:        123456,
	}))

	p, err := a.GetLazyPointer(ctx, "/big.bin")
	require.NoError(t, err)
	require.NotNil(t, p)
	assert.Equal(t, "s3://bucket/big.bin", p.ExternalURL)
	assert.Equal(t, int64(123456), p.Size)
}

func TestRedisAdapter_LazyPointer_MissingReturnsNilNil(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	p, err := a.GetLazyPointer(context.Background(), "/nope")
	require.NoError(t, err)
	assert.Nil(t, p)
}

func TestRedisAdapter_SearchText_FallbackSubstring(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	ctx := context.Background()

	require.NoError(t, a.UpsertChunks(ctx, []vfs.Chunk{
		{ID: "1", PageSlug: "/docs/auth.md", ChunkIndex: 0, Text: "how to configure OAuth tokens"},
		{ID: "2", PageSlug: "/docs/auth.md", ChunkIndex: 1, Text: "api key alternative"},
		{ID: "3", PageSlug: "/blog/intro.md", ChunkIndex: 0, Text: "welcome to the OAuth blog"},
	}))

	hits, err := a.SearchText(ctx, "OAuth", vfs.PathFilter{}, 10)
	require.NoError(t, err)
	assert.Len(t, hits, 2)

	hits, err = a.SearchText(ctx, "OAuth", vfs.PathFilter{PathPrefix: "/docs"}, 10)
	require.NoError(t, err)
	require.Len(t, hits, 1)
	assert.Equal(t, "/docs/auth.md", hits[0].PageSlug)
}

func TestRedisAdapter_SearchText_EmptyPatternListsAll(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	ctx := context.Background()

	require.NoError(t, a.UpsertChunks(ctx, []vfs.Chunk{
		{ID: "1", PageSlug: "/a.md", ChunkIndex: 0, Text: "x"},
		{ID: "2", PageSlug: "/b.md", ChunkIndex: 0, Text: "y"},
	}))

	hits, err := a.SearchText(ctx, "", vfs.PathFilter{}, 10)
	require.NoError(t, err)
	assert.Len(t, hits, 2)
}

func TestRedisAdapter_SearchVector_FailsWithoutRediSearch(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	_, err := a.SearchVector(context.Background(), []float32{1, 0, 0, 0}, vfs.PathFilter{}, 5)
	require.Error(t, err)
}

func TestRedisAdapter_ValidatesConfig(t *testing.T) {
	_, err := NewRedisAdapter(RedisConfig{Dimension: 4})
	require.Error(t, err)

	mr := miniredis.RunT(t)
	_, err = NewRedisAdapter(RedisConfig{Addr: mr.Addr(), Dimension: 0, DisableFTIndex: true})
	require.Error(t, err)
}
