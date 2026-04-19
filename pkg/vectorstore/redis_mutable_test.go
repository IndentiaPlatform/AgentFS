package vectorstore

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"gitlab.lvm.local/indentia/agentfs/pkg/vfs"
)

func TestRedisMutable_UpsertAndGetFile(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	ctx := context.Background()

	rec := vfs.FileRecord{
		Slug:  "/hello.md",
		Type:  vfs.NodeTypeFile,
		Mode:  0o644,
		Size:  11,
		Mtime: time.Date(2026, 4, 18, 12, 0, 0, 0, time.UTC),
	}
	require.NoError(t, a.UpsertFile(ctx, rec))

	got, err := a.GetFile(ctx, "/hello.md")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, vfs.NodeTypeFile, got.Type)
	assert.Equal(t, uint32(0o644), got.Mode)
	assert.Equal(t, int64(11), got.Size)
	assert.True(t, got.Mtime.Equal(rec.Mtime), "mtime round-trips: got %s, want %s", got.Mtime, rec.Mtime)
}

func TestRedisMutable_GetFileMissing(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	got, err := a.GetFile(context.Background(), "/nope")
	require.NoError(t, err)
	assert.Nil(t, got)
}

func TestRedisMutable_DeleteFile(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	ctx := context.Background()

	require.NoError(t, a.UpsertFile(ctx, vfs.FileRecord{Slug: "/a.md", Type: vfs.NodeTypeFile}))
	require.NoError(t, a.UpsertChunks(ctx, []vfs.Chunk{{ID: "c", PageSlug: "/a.md", ChunkIndex: 0, Text: "t"}}))

	require.NoError(t, a.DeleteFile(ctx, "/a.md"))

	got, err := a.GetFile(ctx, "/a.md")
	require.NoError(t, err)
	assert.Nil(t, got)

	chunks, err := a.GetChunksByPage(ctx, "/a.md")
	require.NoError(t, err)
	assert.Empty(t, chunks)
}

func TestRedisMutable_RenameFile(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	ctx := context.Background()

	require.NoError(t, a.UpsertFile(ctx, vfs.FileRecord{Slug: "/old.md", Type: vfs.NodeTypeFile, Size: 5}))
	require.NoError(t, a.UpsertChunks(ctx, []vfs.Chunk{{ID: "c", PageSlug: "/old.md", ChunkIndex: 0, Text: "hello"}}))

	require.NoError(t, a.RenameFile(ctx, "/old.md", "/new.md"))

	newRec, err := a.GetFile(ctx, "/new.md")
	require.NoError(t, err)
	require.NotNil(t, newRec)
	assert.Equal(t, int64(5), newRec.Size)

	oldRec, err := a.GetFile(ctx, "/old.md")
	require.NoError(t, err)
	assert.Nil(t, oldRec)

	chunks, err := a.GetChunksByPage(ctx, "/new.md")
	require.NoError(t, err)
	require.Len(t, chunks, 1)
	assert.Equal(t, "hello", chunks[0].Text)

	oldChunks, err := a.GetChunksByPage(ctx, "/old.md")
	require.NoError(t, err)
	assert.Empty(t, oldChunks)
}

func TestRedisMutable_CreateFileExclusive(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	ctx := context.Background()

	created, err := a.CreateFileExclusive(ctx, vfs.FileRecord{Slug: "/lock", Type: vfs.NodeTypeFile})
	require.NoError(t, err)
	assert.True(t, created)

	// Second attempt must fail (O_EXCL).
	created, err = a.CreateFileExclusive(ctx, vfs.FileRecord{Slug: "/lock", Type: vfs.NodeTypeFile})
	require.NoError(t, err)
	assert.False(t, created)
}

func TestRedisMutable_AcquireRelease(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	ctx := context.Background()

	token, ok, err := a.AcquireLock(ctx, "/foo", 5*time.Second)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotEmpty(t, token)

	_, ok, err = a.AcquireLock(ctx, "/foo", 5*time.Second)
	require.NoError(t, err)
	assert.False(t, ok, "second acquire must fail while held")

	require.NoError(t, a.ReleaseLock(ctx, "/foo", token))

	// Now re-acquire succeeds.
	_, ok, err = a.AcquireLock(ctx, "/foo", 5*time.Second)
	require.NoError(t, err)
	assert.True(t, ok)
}

func TestRedisMutable_Xattrs(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	ctx := context.Background()

	require.NoError(t, a.UpsertFile(ctx, vfs.FileRecord{Slug: "/x", Type: vfs.NodeTypeFile}))

	require.NoError(t, a.SetXattr(ctx, "/x", "user.quarantine", []byte("0;1")))
	require.NoError(t, a.SetXattr(ctx, "/x", "user.author", []byte("leon")))

	v, err := a.GetXattr(ctx, "/x", "user.author")
	require.NoError(t, err)
	assert.Equal(t, []byte("leon"), v)

	names, err := a.ListXattrs(ctx, "/x")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"user.quarantine", "user.author"}, names)

	require.NoError(t, a.RemoveXattr(ctx, "/x", "user.author"))

	v, err = a.GetXattr(ctx, "/x", "user.author")
	require.NoError(t, err)
	assert.Nil(t, v)

	names, err = a.ListXattrs(ctx, "/x")
	require.NoError(t, err)
	assert.Equal(t, []string{"user.quarantine"}, names)
}

func TestRedisMutable_PublishChange_AppendsToStream(t *testing.T) {
	a, _ := newMiniRedisAdapter(t)
	ctx := context.Background()

	ev := vfs.ChangeEvent{Op: "write", Slug: "/a.md", Size: 10, Type: vfs.NodeTypeFile}
	require.NoError(t, a.PublishChange(ctx, ev))
	require.NoError(t, a.PublishChange(ctx, vfs.ChangeEvent{Op: "delete", Slug: "/b.md"}))

	n, err := a.rc.XLen(ctx, redisKeyChanges).Result()
	require.NoError(t, err)
	assert.EqualValues(t, 2, n)
}
