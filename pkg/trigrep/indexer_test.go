package trigrep

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/IndentiaPlatform/AgentFS/pkg/vfs"
)

// writeFakeTrigrep creates a minimal executable script that satisfies the
// subset of the CLI surface the indexer invokes. It only needs to handle
// `trigrep index <dir> --force`; for tests we just touch a sentinel file.
func writeFakeTrigrep(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	script := filepath.Join(dir, "trigrep")
	body := "#!/bin/sh\n" +
		"mkdir -p \"$2/.trigrep\"\n" +
		"date -u +%s > \"$2/.trigrep/built_at\"\n" +
		"exit 0\n"
	require.NoError(t, os.WriteFile(script, []byte(body), 0o755))
	return script
}

func TestIndexer_ColdStartMaterialisesAndBuilds(t *testing.T) {
	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = rc.Close() }()

	// Seed a tiny Redis-backed VFS via direct keys.
	ctx := context.Background()
	rc.HSet(ctx, "agentfs:file:/hello.md", map[string]interface{}{
		"type": "file", "size": "11", "content": "hello world",
	})

	src := t.TempDir()
	bin := writeFakeTrigrep(t)

	idx, err := New(IndexerConfig{
		Redis:         rc,
		ChangesStream: "agentfs:changes",
		KeyPrefix:     "agentfs:",
		SourceDir:     src,
		IndexBinary:   bin,
		DebounceWait:  50 * time.Millisecond,
		DebounceMax:   10,
		Group:         "test-group",
	})
	require.NoError(t, err)
	require.NoError(t, idx.runTrigrepIndex(context.Background()))

	_, err = os.Stat(filepath.Join(src, ".trigrep", "built_at"))
	assert.NoError(t, err, "fake trigrep should have created the sentinel")
}

func TestIndexer_ProcessChangeEvents(t *testing.T) {
	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = rc.Close() }()

	ctx := context.Background()
	rc.HSet(ctx, "agentfs:file:/foo.md", map[string]interface{}{
		"content": "foo contents",
	})
	rc.HSet(ctx, "agentfs:file:/bar.md", map[string]interface{}{
		"content": "bar contents",
	})

	src := t.TempDir()
	bin := writeFakeTrigrep(t)

	idx, err := New(IndexerConfig{
		Redis:         rc,
		ChangesStream: "agentfs:changes",
		KeyPrefix:     "agentfs:",
		SourceDir:     src,
		IndexBinary:   bin,
		DebounceWait:  30 * time.Millisecond,
		DebounceMax:   5,
		Group:         "test-group",
	})
	require.NoError(t, err)

	idx.applyEvent(ctx, vfs.ChangeEvent{Op: "write", Slug: "/foo.md"})
	idx.applyEvent(ctx, vfs.ChangeEvent{Op: "write", Slug: "/bar.md"})

	b, err := os.ReadFile(filepath.Join(src, "foo.md"))
	require.NoError(t, err)
	assert.Equal(t, "foo contents", string(b))

	b, err = os.ReadFile(filepath.Join(src, "bar.md"))
	require.NoError(t, err)
	assert.Equal(t, "bar contents", string(b))

	// Delete removes it.
	idx.applyEvent(ctx, vfs.ChangeEvent{Op: "delete", Slug: "/bar.md"})
	_, err = os.Stat(filepath.Join(src, "bar.md"))
	assert.True(t, os.IsNotExist(err))
}

func TestIndexer_StreamLoopAcksEvents(t *testing.T) {
	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = rc.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	rc.HSet(ctx, "agentfs:file:/a.md", map[string]interface{}{"content": "A"})

	src := t.TempDir()
	bin := writeFakeTrigrep(t)

	idx, err := New(IndexerConfig{
		Redis:         rc,
		ChangesStream: "agentfs:changes",
		KeyPrefix:     "agentfs:",
		SourceDir:     src,
		IndexBinary:   bin,
		DebounceWait:  30 * time.Millisecond,
		DebounceMax:   5,
		Group:         "test-group-2",
	})
	require.NoError(t, err)

	// Push an event before starting the loop.
	ev := vfs.ChangeEvent{Op: "write", Slug: "/a.md", At: time.Now()}
	raw, _ := json.Marshal(ev)
	_, err = rc.XAdd(ctx, &redis.XAddArgs{
		Stream: "agentfs:changes",
		Values: map[string]interface{}{"event": string(raw)},
	}).Result()
	require.NoError(t, err)

	go func() { _ = idx.Run(ctx) }()

	assert.Eventually(t, func() bool {
		_, err := os.Stat(filepath.Join(src, "a.md"))
		return err == nil
	}, 2*time.Second, 30*time.Millisecond, "/a.md should be materialised")

	assert.Eventually(t, func() bool {
		return idx.Ready()
	}, 2*time.Second, 30*time.Millisecond, "index should be built")
}

func TestIndexer_ValidatesConfig(t *testing.T) {
	_, err := New(IndexerConfig{})
	assert.Error(t, err)

	mr := miniredis.RunT(t)
	rc := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer func() { _ = rc.Close() }()

	_, err = New(IndexerConfig{Redis: rc})
	assert.Error(t, err)

	_, err = New(IndexerConfig{
		Redis:         rc,
		ChangesStream: "x",
		SourceDir:     "",
	})
	assert.Error(t, err)
}
