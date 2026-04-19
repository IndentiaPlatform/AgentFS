package vfs

import (
	"regexp"
	"testing"
)

// BenchmarkRegexBaseline measures the cost of validate + compile per call,
// which is what the original Grep code paid on every invocation.
func BenchmarkRegexBaseline(b *testing.B) {
	patterns := []string{
		`^func \w+`,
		`TODO|FIXME|XXX`,
		`error\s*:=`,
		`http\.[A-Z]\w+`,
		`\b\d{4}-\d{2}-\d{2}\b`,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p := patterns[i%len(patterns)]
		if err := validateRegexPattern(p); err != nil {
			b.Fatal(err)
		}
		if _, err := regexp.Compile(p); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkRegexCached measures the new cached path. Same pattern set,
// but second-call onward should hit the map.
func BenchmarkRegexCached(b *testing.B) {
	fs := &VirtualFS{regexCache: make(map[string]*regexp.Regexp, 64)}
	patterns := []string{
		`^func \w+`,
		`TODO|FIXME|XXX`,
		`error\s*:=`,
		`http\.[A-Z]\w+`,
		`\b\d{4}-\d{2}-\d{2}\b`,
	}
	for _, p := range patterns {
		if _, err := fs.compileRegex(p); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := fs.compileRegex(patterns[i%len(patterns)]); err != nil {
			b.Fatal(err)
		}
	}
}
