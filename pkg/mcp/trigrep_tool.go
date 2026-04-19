// Package mcp exposes AgentFS capabilities as MCP tools.
//
// The package deliberately has no FUSE dependency so the MCP server can be
// deployed in a pod that doesn't mount the filesystem (e.g. a read-only
// observer pod). It runs an in-process trigrep indexer the same way the
// FUSE-mount binary does, so two pods can share one Redis without a common
// mount.
package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"

	"github.com/IndentiaPlatform/AgentFS/pkg/trigrep"
)

// TrigrepTool wires `agentfs_regex_search` into an MCP server and shares the
// caller-provided indexer (same one used by the FUSE mount, when co-located).
type TrigrepTool struct {
	Indexer *trigrep.Indexer
}

// RegexSearchResult is the per-match record emitted by the tool.
type RegexSearchResult struct {
	File    string `json:"file"`              // path relative to the mount root
	Line    int    `json:"line,omitempty"`    // 1-based
	Content string `json:"content,omitempty"` // line text (mode=matches)
}

// Register adds the tool to an existing MCP server.
func (t *TrigrepTool) Register(s *server.MCPServer) {
	tool := mcp.NewTool("agentfs_regex_search",
		mcp.WithDescription("Trigram-indexed lexical/regex search over the AgentFS mount. Returns file+line+content matches. "+
			"Prefix pattern with `re:` for regex, `lit:` for explicit literal, or just pass a literal string (default)."),
		mcp.WithString("pattern",
			mcp.Required(),
			mcp.Description("Search pattern. Default: literal. Prefix `re:` to use regex, `lit:` to force literal."),
		),
		mcp.WithString("path",
			mcp.Description("Optional path prefix (relative to mount root) to narrow the search."),
		),
		mcp.WithNumber("limit",
			mcp.Description("Max results. Default 50."),
		),
		mcp.WithString("mode",
			mcp.Description("`matches` (default) returns file+line+content; `files` returns unique file paths only."),
		),
	)
	s.AddTool(tool, t.handle)
}

func (t *TrigrepTool) handle(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	if t.Indexer == nil {
		return mcp.NewToolResultError("trigrep indexer unavailable"), nil
	}
	if !t.Indexer.Ready() {
		return mcp.NewToolResultError("trigrep index not built yet — try again in a few seconds"), nil
	}

	args := req.GetArguments()
	pattern, _ := args["pattern"].(string)
	if pattern == "" {
		return mcp.NewToolResultError("pattern required"), nil
	}
	pathFilter, _ := args["path"].(string)
	mode, _ := args["mode"].(string)
	if mode == "" {
		mode = "matches"
	}
	limit := 50
	if v, ok := args["limit"].(float64); ok && v > 0 {
		limit = int(v)
	}

	results, err := t.runSearch(ctx, pattern, pathFilter, mode, limit)
	if err != nil {
		return mcp.NewToolResultError(fmt.Sprintf("trigrep: %v", err)), nil
	}

	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, r := range results {
		if err := enc.Encode(r); err != nil {
			return mcp.NewToolResultError(err.Error()), nil
		}
	}
	return mcp.NewToolResultText(buf.String()), nil
}

func (t *TrigrepTool) runSearch(ctx context.Context, pattern, pathFilter, mode string, limit int) ([]RegexSearchResult, error) {
	regex, ci := decodePattern(pattern)

	searchRoot := t.Indexer.SourceDir()
	if pathFilter != "" {
		// Sandbox pathFilter below the source dir — no `../` escape.
		clean := filepath.Clean("/" + pathFilter)
		searchRoot = filepath.Join(t.Indexer.SourceDir(), clean)
	}

	args := []string{"search", regex, searchRoot, "--json"}
	if ci {
		args = append(args, "--ignore-case")
	}
	if mode == "files" {
		args = append(args, "--files-with-matches")
	}

	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(cctx, t.Indexer.Binary(), args...)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	if err := cmd.Run(); err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			return nil, nil // non-zero often means zero matches
		}
		return nil, err
	}

	seen := make(map[string]bool)
	var out []RegexSearchResult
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
		rel, err := filepath.Rel(t.Indexer.SourceDir(), rec.File)
		if err != nil {
			rel = rec.File
		}
		switch mode {
		case "files":
			if seen[rel] {
				continue
			}
			seen[rel] = true
			out = append(out, RegexSearchResult{File: rel})
		default:
			out = append(out, RegexSearchResult{File: rel, Line: rec.Line, Content: rec.Content})
		}
		if len(out) >= limit {
			break
		}
	}
	return out, sc.Err()
}

// decodePattern maps an agent-visible pattern string to the regex sent to
// trigrep + whether it should run case-insensitively.
func decodePattern(p string) (regex string, caseInsensitive bool) {
	switch {
	case strings.HasPrefix(p, "re:"):
		return strings.TrimPrefix(p, "re:"), false
	case strings.HasPrefix(p, "i:"):
		return quoteMeta(strings.TrimPrefix(p, "i:")), true
	case strings.HasPrefix(p, "lit:"):
		return quoteMeta(strings.TrimPrefix(p, "lit:")), false
	default:
		return quoteMeta(p), false
	}
}

func quoteMeta(s string) string {
	const specials = `\.+*?()|[]{}^$`
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if strings.IndexByte(specials, s[i]) != -1 {
			b.WriteByte('\\')
		}
		b.WriteByte(s[i])
	}
	return b.String()
}
