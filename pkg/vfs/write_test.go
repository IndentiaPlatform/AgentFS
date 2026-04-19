package vfs_test

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/IndentiaPlatform/AgentFS/pkg/vectorstore"
	"github.com/IndentiaPlatform/AgentFS/pkg/vfs"
)

func newTestFS(t *testing.T) *vfs.VirtualFS {
	t.Helper()
	mr := miniredis.RunT(t)
	store, err := vectorstore.NewRedisAdapter(vectorstore.RedisConfig{
		Addr:           mr.Addr(),
		Dimension:      4,
		DisableFTIndex: true,
		Timeout:        2 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	// Bootstrap an empty PathTree.
	require.NoError(t, store.UpsertPathTree(context.Background(), vfs.PathTree{
		Nodes: map[string]vfs.VirtualNode{
			"/": {Path: "/", Name: "/", IsDir: true},
		},
	}))

	fs := vfs.NewVirtualFS(store, nil, nil)
	require.NoError(t, fs.Init(context.Background()))
	return fs
}

func TestVirtualFS_PutAndReadText(t *testing.T) {
	ctx := context.Background()
	fs := newTestFS(t)

	require.NoError(t, fs.Put(ctx, "/hello.md", []byte("# Hello\n\nWorld"), 0o644, time.Now()))

	text, err := fs.Cat(ctx, "/hello.md")
	require.NoError(t, err)
	assert.Contains(t, text, "Hello")
	assert.Contains(t, text, "World")

	stat, err := fs.Stat("/hello.md")
	require.NoError(t, err)
	assert.False(t, stat.IsDir)
	assert.EqualValues(t, len("# Hello\n\nWorld"), stat.Size)
}

func TestVirtualFS_PutBinary_StoresAsBlob(t *testing.T) {
	ctx := context.Background()
	fs := newTestFS(t)

	bin := []byte{0x89, 'P', 'N', 'G', 0, 1, 2, 3}
	require.NoError(t, fs.Put(ctx, "/logo.png", bin, 0o644, time.Now()))

	raw, err := fs.ReadFileRaw(ctx, "/logo.png")
	require.NoError(t, err)
	assert.Equal(t, bin, raw)
}

func TestVirtualFS_Delete(t *testing.T) {
	ctx := context.Background()
	fs := newTestFS(t)

	require.NoError(t, fs.Put(ctx, "/a.md", []byte("a"), 0o644, time.Now()))
	require.NoError(t, fs.Delete(ctx, "/a.md"))

	_, err := fs.Stat("/a.md")
	assert.Error(t, err)
}

func TestVirtualFS_Rename_File(t *testing.T) {
	ctx := context.Background()
	fs := newTestFS(t)

	require.NoError(t, fs.Put(ctx, "/old.md", []byte("keep me"), 0o644, time.Now()))
	require.NoError(t, fs.Rename(ctx, "/old.md", "/new.md"))

	_, err := fs.Stat("/old.md")
	assert.Error(t, err)

	text, err := fs.Cat(ctx, "/new.md")
	require.NoError(t, err)
	assert.Equal(t, "keep me", text)
}

func TestVirtualFS_Rename_Directory_CarriesNestedFiles(t *testing.T) {
	ctx := context.Background()
	fs := newTestFS(t)

	require.NoError(t, fs.Mkdir(ctx, "/src", 0o755))
	require.NoError(t, fs.Put(ctx, "/src/main.go", []byte("package main"), 0o644, time.Now()))

	require.NoError(t, fs.Rename(ctx, "/src", "/app"))

	_, err := fs.Stat("/src/main.go")
	assert.Error(t, err)

	stat, err := fs.Stat("/app/main.go")
	require.NoError(t, err)
	assert.False(t, stat.IsDir)

	text, err := fs.Cat(ctx, "/app/main.go")
	require.NoError(t, err)
	assert.Equal(t, "package main", text)
}

func TestVirtualFS_Mkdir_Idempotent(t *testing.T) {
	ctx := context.Background()
	fs := newTestFS(t)

	require.NoError(t, fs.Mkdir(ctx, "/dir", 0o755))
	require.NoError(t, fs.Mkdir(ctx, "/dir", 0o755))

	stat, err := fs.Stat("/dir")
	require.NoError(t, err)
	assert.True(t, stat.IsDir)
}

func TestVirtualFS_Rmdir_RefusesNonEmpty(t *testing.T) {
	ctx := context.Background()
	fs := newTestFS(t)

	require.NoError(t, fs.Mkdir(ctx, "/d", 0o755))
	require.NoError(t, fs.Put(ctx, "/d/x", []byte("x"), 0o644, time.Now()))

	err := fs.Rmdir(ctx, "/d")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not empty")
}

func TestVirtualFS_ByteExactReadback_TrailingNewline(t *testing.T) {
	ctx := context.Background()
	fs := newTestFS(t)

	// Regression: chunker's TrimSpace used to drop trailing \n, producing a 1-byte
	// shortfall that NFS on FUSE-T padded with \x00 — breaking git commit.
	cases := map[string][]byte{
		"trailing-newline":   []byte("initial\n"),
		"no-trailing":        []byte("initial"),
		"multiple-newlines":  []byte("line1\nline2\n\nline4\n"),
		"trailing-spaces":    []byte("text  \t\n"),
		"leading-whitespace": []byte("\n   indented\n"),
		"empty":              []byte{},
		"single-byte":        []byte("x"),
	}

	for name, want := range cases {
		t.Run(name, func(t *testing.T) {
			path := "/t_" + name
			require.NoError(t, fs.Put(ctx, path, want, 0o644, time.Now()))

			got, err := fs.ReadFileRaw(ctx, path)
			require.NoError(t, err)
			assert.Equal(t, want, got, "ReadFileRaw must be byte-exact for %s", name)

			stat, err := fs.Stat(path)
			require.NoError(t, err)
			assert.EqualValues(t, len(want), stat.Size, "stat.Size must match written bytes for %s", name)
		})
	}
}

func TestVirtualFS_Put_OverwriteReplacesChunks(t *testing.T) {
	ctx := context.Background()
	fs := newTestFS(t)

	require.NoError(t, fs.Put(ctx, "/a.md", []byte("old content one two three"), 0o644, time.Now()))
	require.NoError(t, fs.Put(ctx, "/a.md", []byte("brand new"), 0o644, time.Now()))

	text, err := fs.Cat(ctx, "/a.md")
	require.NoError(t, err)
	assert.Equal(t, "brand new", text)
}
