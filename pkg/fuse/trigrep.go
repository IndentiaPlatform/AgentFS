//go:build fuse
// +build fuse

package fuse

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	fuselib "github.com/winfsp/cgofuse/fuse"

	"gitlab.lvm.local/indentia/agentfs/pkg/trigrep"
)

// trigrepPrefix is the reserved virtual namespace. Any path starting here is
// served by TrigrepHandler instead of the regular VFS/Redis-backed logic.
const trigrepPrefix = "/.trigrep"

// TrigrepConfig is passed into NewWithCache to enable the /.trigrep/ namespace.
type TrigrepConfig struct {
	Indexer *trigrep.Indexer
}

// TrigrepHandler serves the virtual /.trigrep/<query>/ tree. It shells out to
// the trigrep CLI and caches results per query for a short TTL. Results are
// also invalidated whenever the indexer completes a rebuild.
type TrigrepHandler struct {
	idx     *trigrep.Indexer
	cacheTTL time.Duration

	mu      sync.Mutex
	results map[string]*cachedTrigrepResult

	// match-file rendering cache: key = "<query>\x00<relpath>"
	fileMu    sync.Mutex
	files     map[string]*cachedTrigrepFile
}

type cachedTrigrepResult struct {
	files   []string // relative paths with matches
	expires time.Time
}

type cachedTrigrepFile struct {
	content []byte // pre-rendered "path:line:content\n" lines
	expires time.Time
}

// newTrigrepHandler wires up the indexer + listens for rebuild notifications.
func newTrigrepHandler(idx *trigrep.Indexer) *TrigrepHandler {
	h := &TrigrepHandler{
		idx:      idx,
		cacheTTL: 5 * time.Second,
		results:  make(map[string]*cachedTrigrepResult),
		files:    make(map[string]*cachedTrigrepFile),
	}
	go func() {
		for range idx.OnRebuild() {
			h.flushCache()
		}
	}()
	return h
}

func (h *TrigrepHandler) flushCache() {
	h.mu.Lock()
	h.results = make(map[string]*cachedTrigrepResult)
	h.mu.Unlock()
	h.fileMu.Lock()
	h.files = make(map[string]*cachedTrigrepFile)
	h.fileMu.Unlock()
}

// isTrigrepPath reports whether a FUSE path falls under the virtual namespace.
func isTrigrepPath(p string) bool {
	return p == trigrepPrefix || strings.HasPrefix(p, trigrepPrefix+"/")
}

// parseTrigrepPath decomposes a path into (query, rel) components.
//   /.trigrep                    → ("", "", root=true)
//   /.trigrep/<q>                → (q, "", root=false)
//   /.trigrep/<q>/<relpath>      → (q, <relpath>, root=false)
func parseTrigrepPath(p string) (query, rel string, root bool) {
	rest := strings.TrimPrefix(p, trigrepPrefix)
	rest = strings.TrimPrefix(rest, "/")
	if rest == "" {
		return "", "", true
	}
	parts := strings.SplitN(rest, "/", 2)
	q, _ := url.PathUnescape(parts[0])
	if len(parts) == 1 {
		return q, "", false
	}
	return q, parts[1], false
}

// trigrepGetattr fills stat for a virtual path. Returns 0 on success or a
// negative errno on failure.
func (f *AgentFuse) trigrepGetattr(path string, stat *fuselib.Stat_t) int {
	if f.trigrep == nil || f.trigrep.idx == nil {
		return -fuselib.ENOENT
	}
	now := time.Now()
	ts := fuselib.NewTimespec(now)
	query, rel, root := parseTrigrepPath(path)
	switch {
	case root:
		stat.Mode = fuselib.S_IFDIR | 0o555
		stat.Nlink = 1
	case rel == "":
		if query == "" {
			return -fuselib.ENOENT
		}
		// /.trigrep/<q> is always a (virtual) directory.
		stat.Mode = fuselib.S_IFDIR | 0o555
		stat.Nlink = 1
	default:
		files, err := f.trigrep.resolve(query)
		if err != nil || !containsString(files, rel) {
			return -fuselib.ENOENT
		}
		content, err := f.trigrep.renderFile(query, rel)
		if err != nil {
			return -fuselib.EIO
		}
		stat.Mode = fuselib.S_IFREG | 0o444
		stat.Size = int64(len(content))
		stat.Nlink = 1
	}
	stat.Mtim = ts
	stat.Atim = ts
	stat.Ctim = ts
	stat.Birthtim = ts
	return 0
}

// trigrepReaddir fills directory entries for a virtual path.
func (f *AgentFuse) trigrepReaddir(path string, fill func(name string, stat *fuselib.Stat_t, ofst int64) bool) int {
	fill(".", nil, 0)
	fill("..", nil, 0)

	if f.trigrep == nil || f.trigrep.idx == nil {
		return 0
	}
	query, rel, root := parseTrigrepPath(path)
	if root {
		// Root is intentionally empty — query paths are agent-invented.
		return 0
	}
	if rel != "" {
		// Nested listings not supported.
		return 0
	}
	files, err := f.trigrep.resolve(query)
	if err != nil {
		return 0
	}

	// Surface results with their relative path components collapsed into one
	// entry per file. Filesystem convention: show the leaf name; full path
	// becomes redundant if multiple files share a leaf. We flatten the whole
	// relpath into one "entry name" using / → '%2F' so the agent can still
	// reconstruct the source path.
	seen := make(map[string]bool)
	for _, rp := range files {
		entry := url.PathEscape(rp)
		if seen[entry] {
			continue
		}
		seen[entry] = true
		if !fill(entry, nil, 0) {
			break
		}
	}
	return 0
}

// trigrepOpenRead returns a pre-rendered content buffer for /.trigrep/<q>/<p>.
// We pre-render in Open so subsequent Reads are in-memory copies.
func (f *AgentFuse) trigrepOpen(path string) ([]byte, int) {
	if f.trigrep == nil || f.trigrep.idx == nil {
		return nil, -fuselib.ENOENT
	}
	query, rawRel, _ := parseTrigrepPath(path)
	if query == "" || rawRel == "" {
		return nil, -fuselib.EISDIR
	}
	rel, err := url.PathUnescape(rawRel)
	if err != nil {
		rel = rawRel
	}
	files, err := f.trigrep.resolve(query)
	if err != nil {
		return nil, -fuselib.EIO
	}
	if !containsString(files, rel) {
		return nil, -fuselib.ENOENT
	}
	content, err := f.trigrep.renderFile(query, rel)
	if err != nil {
		return nil, -fuselib.EIO
	}
	return content, 0
}

// -------- TrigrepHandler internals (shell-out + cache) --------

// queryToArgs turns an agent-supplied query into a trigrep pattern.
// Prefix `re:` → regex as-is. Prefix `lit:` → escape for literal. Default: literal.
func queryToArgs(q string) (pattern string, caseSensitive bool) {
	caseSensitive = true
	switch {
	case strings.HasPrefix(q, "re:"):
		return strings.TrimPrefix(q, "re:"), true
	case strings.HasPrefix(q, "relit:"), strings.HasPrefix(q, "i:"):
		return regexpQuoteMeta(strings.TrimPrefix(strings.TrimPrefix(q, "relit:"), "i:")), false
	case strings.HasPrefix(q, "lit:"):
		return regexpQuoteMeta(strings.TrimPrefix(q, "lit:")), true
	default:
		return regexpQuoteMeta(q), true
	}
}

// regexpQuoteMeta — copy of regexp.QuoteMeta sans importing regexp just for
// this one use (keeps the build surface light).
func regexpQuoteMeta(s string) string {
	const specialBytes = `\.+*?()|[]{}^$`
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if strings.IndexByte(specialBytes, s[i]) != -1 {
			b.WriteByte('\\')
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// resolve returns the set of relative paths with matches for a query, cached.
func (h *TrigrepHandler) resolve(query string) ([]string, error) {
	if query == "" {
		return nil, nil
	}
	h.mu.Lock()
	if r, ok := h.results[query]; ok && time.Now().Before(r.expires) {
		files := append([]string(nil), r.files...)
		h.mu.Unlock()
		return files, nil
	}
	h.mu.Unlock()

	files, err := h.runFilesOnly(query)
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	h.results[query] = &cachedTrigrepResult{files: files, expires: time.Now().Add(h.cacheTTL)}
	h.mu.Unlock()
	return files, nil
}

func (h *TrigrepHandler) runFilesOnly(query string) ([]string, error) {
	pattern, caseSensitive := queryToArgs(query)
	args := []string{"search", pattern, h.idx.SourceDir(), "--files-with-matches", "--json"}
	if !caseSensitive {
		args = append(args, "--ignore-case")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, h.idx.Binary(), args...)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	if err := cmd.Run(); err != nil {
		// trigrep exits non-zero on zero matches — treat as empty.
		if _, ok := err.(*exec.ExitError); ok {
			return nil, nil
		}
		return nil, err
	}
	return parseFilesJSON(stdout.Bytes(), h.idx.SourceDir())
}

// parseFilesJSON reads NDJSON from trigrep search --files-with-matches. When
// --files-with-matches is set, trigrep still emits one JSON line per MATCH
// (not one per file); we dedupe by path.
func parseFilesJSON(raw []byte, sourceDir string) ([]string, error) {
	seen := make(map[string]bool)
	var out []string
	sc := bufio.NewScanner(bytes.NewReader(raw))
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var rec struct {
			File    string `json:"file"`
			Line    int    `json:"line"`
			Content string `json:"content"`
		}
		if err := json.Unmarshal(line, &rec); err != nil {
			continue
		}
		rel, err := filepath.Rel(sourceDir, rec.File)
		if err != nil || strings.HasPrefix(rel, "..") {
			rel = rec.File
		}
		if !seen[rel] {
			seen[rel] = true
			out = append(out, rel)
		}
	}
	return out, sc.Err()
}

// renderFile returns grep-n style content for /.trigrep/<q>/<rel>.
// Format: "<rel>:<line>:<content>\n" per match line.
func (h *TrigrepHandler) renderFile(query, rel string) ([]byte, error) {
	key := query + "\x00" + rel
	h.fileMu.Lock()
	if f, ok := h.files[key]; ok && time.Now().Before(f.expires) {
		out := append([]byte(nil), f.content...)
		h.fileMu.Unlock()
		return out, nil
	}
	h.fileMu.Unlock()

	pattern, caseSensitive := queryToArgs(query)
	// Restrict search to the single file for a bounded payload.
	target := filepath.Join(h.idx.SourceDir(), rel)
	args := []string{"search", pattern, target, "--json"}
	if !caseSensitive {
		args = append(args, "--ignore-case")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, h.idx.Binary(), args...)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	if err := cmd.Run(); err != nil {
		if _, ok := err.(*exec.ExitError); ok {
			// No matches.
			return []byte{}, nil
		}
		return nil, err
	}

	var buf bytes.Buffer
	sc := bufio.NewScanner(bytes.NewReader(stdout.Bytes()))
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for sc.Scan() {
		var rec struct {
			File    string `json:"file"`
			Line    int    `json:"line"`
			Content string `json:"content"`
		}
		if err := json.Unmarshal(sc.Bytes(), &rec); err != nil {
			continue
		}
		fmt.Fprintf(&buf, "%s:%d:%s\n", rel, rec.Line, rec.Content)
	}

	h.fileMu.Lock()
	h.files[key] = &cachedTrigrepFile{content: buf.Bytes(), expires: time.Now().Add(h.cacheTTL)}
	h.fileMu.Unlock()
	return append([]byte(nil), buf.Bytes()...), nil
}

func containsString(xs []string, s string) bool {
	for _, x := range xs {
		if x == s {
			return true
		}
	}
	return false
}
