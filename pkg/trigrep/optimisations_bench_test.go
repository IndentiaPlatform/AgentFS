package trigrep

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/IndentiaPlatform/AgentFS/pkg/vfs"
)

// BenchmarkChangeEventBaseline is the original allocation profile: a fresh
// ChangeEvent per iteration plus the []byte cast.
func BenchmarkChangeEventBaseline(b *testing.B) {
	raw, _ := json.Marshal(vfs.ChangeEvent{Op: "write", Slug: "docs/readme.md"})
	rawStr := string(raw)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var ev vfs.ChangeEvent
		if err := json.Unmarshal([]byte(rawStr), &ev); err != nil {
			b.Fatal(err)
		}
		_ = ev
	}
}

// BenchmarkChangeEventReused mirrors the new processMessages pattern: one
// ChangeEvent reused across iterations, reset between events.
func BenchmarkChangeEventReused(b *testing.B) {
	raw, _ := json.Marshal(vfs.ChangeEvent{Op: "write", Slug: "docs/readme.md"})
	rawStr := string(raw)
	b.ReportAllocs()
	b.ResetTimer()
	var ev vfs.ChangeEvent
	for i := 0; i < b.N; i++ {
		ev = vfs.ChangeEvent{}
		if err := json.Unmarshal([]byte(rawStr), &ev); err != nil {
			b.Fatal(err)
		}
		_ = ev
	}
}

// BenchmarkMkdirBaseline simulates the original applyEvent path: MkdirAll on
// every event, even if the directory was just created.
func BenchmarkMkdirBaseline(b *testing.B) {
	root := b.TempDir()
	dirs := make([]string, 16)
	for i := range dirs {
		dirs[i] = filepath.Join(root, fmt.Sprintf("d%02d", i))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := os.MkdirAll(dirs[i%len(dirs)], 0o755); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkMkdirCached uses the new ensureDir memoisation.
func BenchmarkMkdirCached(b *testing.B) {
	root := b.TempDir()
	idx := &Indexer{
		dirCache: make(map[string]struct{}, 256),
	}
	// Make sure the dirCache mutex field exists (zero value is fine).
	_ = sync.Mutex{}
	dirs := make([]string, 16)
	for i := range dirs {
		dirs[i] = filepath.Join(root, fmt.Sprintf("d%02d", i))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := idx.ensureDir(dirs[i%len(dirs)]); err != nil {
			b.Fatal(err)
		}
	}
}
