package janitor

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLeaderElection_OnlyOneActs(t *testing.T) {
	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = rc.Close() }()

	// Two janitor instances contending for the same lock.
	j1, err := New(Config{
		Redis: rc, Interval: time.Hour, LeaseTTL: 30 * time.Second,
		Repos: []RepoConfig{{Path: "/nonexistent"}},
	})
	require.NoError(t, err)
	j2, err := New(Config{
		Redis: rc, Interval: time.Hour, LeaseTTL: 30 * time.Second,
		Repos: []RepoConfig{{Path: "/nonexistent"}},
	})
	require.NoError(t, err)

	ctx := context.Background()

	acquired1, err := j1.acquireLock(ctx)
	require.NoError(t, err)
	assert.True(t, acquired1, "first instance should acquire")

	acquired2, err := j2.acquireLock(ctx)
	require.NoError(t, err)
	assert.False(t, acquired2, "second instance must not acquire while first holds")

	j1.releaseLock(ctx)

	acquired2, err = j2.acquireLock(ctx)
	require.NoError(t, err)
	assert.True(t, acquired2, "second instance acquires after first releases")
}

func TestReleaseLock_DoesNotDeleteOthersLease(t *testing.T) {
	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = rc.Close() }()

	j1, _ := New(Config{
		Redis: rc, Interval: time.Hour, LeaseTTL: 30 * time.Second,
		Repos: []RepoConfig{{Path: "/nonexistent"}},
	})
	j2, _ := New(Config{
		Redis: rc, Interval: time.Hour, LeaseTTL: 30 * time.Second,
		Repos: []RepoConfig{{Path: "/nonexistent"}},
	})
	ctx := context.Background()

	ok, _ := j1.acquireLock(ctx)
	require.True(t, ok)

	// j2 tries to release even though it doesn't hold the lock — its token is empty
	// so no REDIS call is made; verify the lease survives.
	j2.releaseLock(ctx)

	// j1 still holds — j2's acquire fails.
	ok, _ = j2.acquireLock(ctx)
	assert.False(t, ok, "j1's lease must still be held after j2's no-op release")
}

func TestGCRateLimit_OnePerInterval(t *testing.T) {
	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = rc.Close() }()

	j, err := New(Config{
		Redis: rc, Interval: time.Hour, LeaseTTL: 30 * time.Second,
		GCInterval: 5 * time.Minute,
		Repos:      []RepoConfig{{Path: "/dev/null"}},
	})
	require.NoError(t, err)

	ctx := context.Background()
	repo := j.cfg.Repos[0]
	gcKey := "agentfs:janitor:gc:" + repo.Path

	// First call claims the slot. The actual `git gc` will fail on /dev/null
	// but the rate-limit key is set BEFORE git runs, so the failure path
	// drops it. We test the rate-limit semantics by inspecting Redis state.
	_ = j.maybeGC(ctx, repo) // git gc fails on /dev/null → key gets dropped

	// Pre-set the key as if a previous successful gc ran; second call must skip.
	require.NoError(t, rc.Set(ctx, gcKey, "previous", 5*time.Minute).Err())
	err = j.maybeGC(ctx, repo)
	require.NoError(t, err, "skip path must succeed quietly")
	val, _ := rc.Get(ctx, gcKey).Result()
	assert.Equal(t, "previous", val, "rate-limit key must not be overwritten by skipped run")
}

func TestConfigValidation(t *testing.T) {
	_, err := New(Config{})
	assert.Error(t, err, "missing Redis")

	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = rc.Close() }()

	_, err = New(Config{Redis: rc})
	assert.Error(t, err, "missing repos")

	j, err := New(Config{
		Redis: rc,
		Repos: []RepoConfig{{Path: "/tmp"}},
	})
	require.NoError(t, err)
	// Defaults applied.
	assert.Equal(t, "origin", j.cfg.Repos[0].Remote)
	assert.Equal(t, "main", j.cfg.Repos[0].MainBranch)
	assert.Equal(t, 60*time.Second, j.cfg.Interval)
	assert.Equal(t, 90*time.Second, j.cfg.LeaseTTL)
}
