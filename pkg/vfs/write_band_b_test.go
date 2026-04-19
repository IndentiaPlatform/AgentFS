package vfs_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/IndentiaPlatform/AgentFS/pkg/vfs"
)

func TestVirtualFS_Chmod(t *testing.T) {
	ctx := context.Background()
	fs := newTestFS(t)

	require.NoError(t, fs.Put(ctx, "/run.sh", []byte("#!/bin/sh\necho hi"), 0o644, time.Now()))
	require.NoError(t, fs.Chmod(ctx, "/run.sh", 0o755))
}

func TestVirtualFS_Utimens_PropagatesMtimeToStat(t *testing.T) {
	ctx := context.Background()
	fs := newTestFS(t)

	require.NoError(t, fs.Put(ctx, "/a", []byte("x"), 0o644, time.Now()))

	want := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	require.NoError(t, fs.Utimens(ctx, "/a", want, want))

	stat, err := fs.Stat("/a")
	require.NoError(t, err)
	assert.True(t, stat.ModTime.Equal(want), "stat.ModTime = %s, want %s", stat.ModTime, want)
}

func TestVirtualFS_Symlink_ReadlinkRoundtrip(t *testing.T) {
	ctx := context.Background()
	fs := newTestFS(t)

	require.NoError(t, fs.Mkdir(ctx, "/node_modules", 0o755))
	require.NoError(t, fs.Mkdir(ctx, "/node_modules/.bin", 0o755))
	require.NoError(t, fs.Symlink(ctx, "../.bin/prettier", "/node_modules/.bin/prettier"))

	target, err := fs.Readlink(ctx, "/node_modules/.bin/prettier")
	require.NoError(t, err)
	assert.Equal(t, "../.bin/prettier", target)
}

func TestVirtualFS_Symlink_RefusesOverwrite(t *testing.T) {
	ctx := context.Background()
	fs := newTestFS(t)

	require.NoError(t, fs.Put(ctx, "/a", []byte("x"), 0o644, time.Now()))
	err := fs.Symlink(ctx, "/b", "/a")
	require.Error(t, err)
}

func TestVirtualFS_Xattr_Roundtrip(t *testing.T) {
	ctx := context.Background()
	fs := newTestFS(t)

	require.NoError(t, fs.Put(ctx, "/a", []byte("x"), 0o644, time.Now()))
	require.NoError(t, fs.SetXattr(ctx, "/a", "user.quarantine", []byte("0;1")))

	v, err := fs.GetXattr(ctx, "/a", "user.quarantine")
	require.NoError(t, err)
	assert.Equal(t, []byte("0;1"), v)

	names, err := fs.ListXattrs(ctx, "/a")
	require.NoError(t, err)
	assert.Contains(t, names, "user.quarantine")

	require.NoError(t, fs.RemoveXattr(ctx, "/a", "user.quarantine"))

	v, err = fs.GetXattr(ctx, "/a", "user.quarantine")
	require.NoError(t, err)
	assert.Nil(t, v)
}

func TestVirtualFS_CreateExclusive_GitIndexLockPattern(t *testing.T) {
	ctx := context.Background()
	fs := newTestFS(t)

	// First writer wins.
	require.NoError(t, fs.CreateExclusive(ctx, "/.git/index.lock", 0o644))

	// Second writer must see ErrExists.
	err := fs.CreateExclusive(ctx, "/.git/index.lock", 0o644)
	assert.ErrorIs(t, err, vfs.ErrExists)

	// After deleting the lock, another writer can claim it.
	require.NoError(t, fs.Delete(ctx, "/.git/index.lock"))
	require.NoError(t, fs.CreateExclusive(ctx, "/.git/index.lock", 0o644))
}

func TestVirtualFS_Lock_Advisory(t *testing.T) {
	ctx := context.Background()
	fs := newTestFS(t)

	token, ok, err := fs.Lock(ctx, "/pkg.json", 5*time.Second)
	require.NoError(t, err)
	require.True(t, ok)

	_, ok, err = fs.Lock(ctx, "/pkg.json", 5*time.Second)
	require.NoError(t, err)
	assert.False(t, ok)

	require.NoError(t, fs.Unlock(ctx, "/pkg.json", token))

	_, ok, err = fs.Lock(ctx, "/pkg.json", 5*time.Second)
	require.NoError(t, err)
	assert.True(t, ok)
}
