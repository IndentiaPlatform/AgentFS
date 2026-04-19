// agentfs-grep is a drop-in `grep` wrapper that uses trigrep to skip files
// that cannot contain the pattern, then hands the narrow candidate list to
// the real /bin/grep for actual matching.
//
// Installation pattern:
//
//	# pod startup
//	ln -sf /usr/local/bin/agentfs-grep /usr/local/bin/grep
//	# PATH already has /usr/local/bin first
//
// From the agent's perspective `grep -r foo /mnt/agentfs/repo` now runs
// in O(hits) instead of O(files) — turning a 500 ms FUSE stat-storm into
// ~3 ms of trigrep lookup + a handful of real grep invocations.
//
// The wrapper is CLI-compatible for the common flags (-r/-R, -i, -w, -l,
// -n, -H, -c, -v, --include, --exclude, -A/-B/-C context). Unknown flags
// or grep invocations that invert the match (-v) or need to touch every
// file anyway are transparently delegated to the real grep.
//
// Build: go build ./cmd/agentfs-grep
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/IndentiaPlatform/AgentFS/pkg/trigrep"
)

const realGrep = "/bin/grep"

// trigrepSourceDirs lists the on-disk mirror(s) where trigrep indices live.
// We detect these via env or the env-free convention /var/cache/agentfs/*/trigrep-src.
// A path under an agentfs mount maps to the mirror 1:1 by stripping the mount root.
type mountMap struct {
	MountRoot string // e.g. /mnt/agentfs
	Mirror    string // e.g. /var/cache/agentfs/trigrep-src
}

func discoverMounts() []mountMap {
	// Env first.
	if v := os.Getenv("AGENTFS_GREP_MOUNTS"); v != "" {
		var out []mountMap
		for _, pair := range strings.Split(v, ",") {
			parts := strings.SplitN(pair, "=", 2)
			if len(parts) == 2 {
				out = append(out, mountMap{MountRoot: parts[0], Mirror: parts[1]})
			}
		}
		return out
	}
	// Conventional location.
	cacheRoot := "/var/cache/agentfs"
	entries, _ := os.ReadDir(cacheRoot)
	var out []mountMap
	for _, e := range entries {
		mirror := filepath.Join(cacheRoot, e.Name(), "trigrep-src")
		if _, err := os.Stat(filepath.Join(mirror, ".trigrep")); err == nil {
			// Default: mount at /mnt/<tenant>. Override via env if different.
			out = append(out, mountMap{
				MountRoot: "/mnt/" + e.Name(),
				Mirror:    mirror,
			})
		}
	}
	return out
}

// grepArgs is the parsed minimum we need to decide whether to use trigrep.
type grepArgs struct {
	pattern    string
	targets    []string // positional paths
	recursive  bool
	ignoreCase bool
	wordRegexp bool
	fixedStr   bool
	invert     bool
	extendedRE bool     // -E
	filesOnly  bool     // -l / --files-with-matches
	passthru   []string // everything else, forwarded verbatim to grep
}

// parseArgs is a pragmatic parser that handles the flags we inspect.
// Everything else is copied into passthru. Single-char clusters (-nH) are
// split to expose each flag.
func parseArgs(raw []string) (*grepArgs, error) {
	out := &grepArgs{}
	i := 0
	seenPattern := false

	takesVal := map[string]bool{
		"-e": true, "-f": true, "-A": true, "-B": true, "-C": true,
		"-m": true, "-d": true, "-D": true, "--include": true,
		"--exclude": true, "--exclude-from": true,
		"--exclude-dir": true, "--color": true, "--colour": true,
		"--max-count": true, "--regexp": true, "--file": true,
	}

	for i < len(raw) {
		a := raw[i]
		switch {
		case a == "--":
			out.passthru = append(out.passthru, raw[i:]...)
			i = len(raw)
		case a == "-r" || a == "-R" || a == "--recursive":
			out.recursive = true
			out.passthru = append(out.passthru, a)
		case a == "-i" || a == "--ignore-case":
			out.ignoreCase = true
			out.passthru = append(out.passthru, a)
		case a == "-w" || a == "--word-regexp":
			out.wordRegexp = true
			out.passthru = append(out.passthru, a)
		case a == "-F" || a == "--fixed-strings":
			out.fixedStr = true
			out.passthru = append(out.passthru, a)
		case a == "-l" || a == "--files-with-matches":
			out.filesOnly = true
			out.passthru = append(out.passthru, a)
		case a == "-v" || a == "--invert-match":
			out.invert = true
			out.passthru = append(out.passthru, a)
		case a == "-E" || a == "--extended-regexp":
			out.extendedRE = true
			out.passthru = append(out.passthru, a)
		case a == "-e" || a == "--regexp":
			// grep -e PATTERN
			if i+1 >= len(raw) {
				return nil, fmt.Errorf("grep: option %q requires an argument", a)
			}
			if !seenPattern {
				out.pattern = raw[i+1]
				seenPattern = true
			}
			out.passthru = append(out.passthru, a, raw[i+1])
			i++
		case strings.HasPrefix(a, "--") && strings.Contains(a, "="):
			out.passthru = append(out.passthru, a)
		case strings.HasPrefix(a, "--"):
			if takesVal[a] && i+1 < len(raw) {
				out.passthru = append(out.passthru, a, raw[i+1])
				i++
			} else {
				out.passthru = append(out.passthru, a)
			}
		case strings.HasPrefix(a, "-") && len(a) > 1 && a != "-":
			if takesVal[a] && i+1 < len(raw) {
				out.passthru = append(out.passthru, a, raw[i+1])
				i++
			} else if len(a) > 2 && !takesVal[a[:2]] {
				// Expand clustered short flags: -nH → -n -H
				for _, c := range a[1:] {
					f := "-" + string(c)
					switch f {
					case "-r", "-R":
						out.recursive = true
					case "-i":
						out.ignoreCase = true
					case "-w":
						out.wordRegexp = true
					case "-F":
						out.fixedStr = true
					case "-v":
						out.invert = true
					case "-E":
						out.extendedRE = true
					case "-l":
						out.filesOnly = true
					}
					out.passthru = append(out.passthru, f)
				}
			} else {
				out.passthru = append(out.passthru, a)
			}
		default:
			if !seenPattern {
				out.pattern = a
				seenPattern = true
			} else {
				out.targets = append(out.targets, a)
			}
		}
		i++
	}
	return out, nil
}

// findMirror returns the trigrep mirror root for a path under an AgentFS mount,
// plus the relative path inside that mirror. Returns "" when the path is not
// under a known mount.
func findMirror(p string, mounts []mountMap) (mirror, rel string) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", ""
	}
	for _, m := range mounts {
		root := filepath.Clean(m.MountRoot)
		if abs == root || strings.HasPrefix(abs, root+"/") {
			rel, _ := filepath.Rel(root, abs)
			return m.Mirror, rel
		}
	}
	return "", ""
}

// trigrepFiles invokes trigrep to get candidate file paths. Returns absolute
// paths in the REAL mount (not mirror) by substituting the mirror root.
func trigrepFiles(binary, mirror, pattern string, args *grepArgs) ([]string, error) {
	// Decompose the pattern for trigrep. We always run real grep afterwards,
	// so trigrep's job is candidate narrowing — false-positives are tolerated,
	// false-negatives are not. For the sake of keeping semantics correct when
	// word-regexp / case-insensitive / fixed-string are set, we either pass
	// the raw pattern to trigrep or fall back to no-narrowing (all files).
	trigrepArgs := []string{"search", pattern, mirror, "--files-with-matches", "--json"}
	if args.fixedStr {
		// Trigrep takes regex; escape the literal.
		trigrepArgs[1] = regexpQuoteMeta(pattern)
	}
	if args.ignoreCase {
		trigrepArgs = append(trigrepArgs, "--ignore-case")
	}
	if args.wordRegexp {
		trigrepArgs = append(trigrepArgs, "--word-regexp")
	}

	cmd := exec.Command(binary, trigrepArgs...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if os.Getenv("AGENTFS_GREP_DEBUG") == "1" {
		fmt.Fprintf(os.Stderr, "agentfs-grep: trigrep %v\n", trigrepArgs)
	}
	if err := cmd.Run(); err != nil {
		// Non-zero exit with empty output means "no matches" — fine.
		if ee, ok := err.(*exec.ExitError); ok && ee.ExitCode() == 1 {
			return nil, nil
		}
		return nil, fmt.Errorf("trigrep: %v (stderr: %s)", err, stderr.String())
	}

	seen := make(map[string]bool)
	var files []string
	sc := bufio.NewScanner(&stdout)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var rec struct {
			File string `json:"file"`
		}
		if err := json.Unmarshal(line, &rec); err != nil {
			continue
		}
		if seen[rec.File] {
			continue
		}
		seen[rec.File] = true
		files = append(files, rec.File)
	}
	if os.Getenv("AGENTFS_GREP_DEBUG") == "1" {
		fmt.Fprintf(os.Stderr, "agentfs-grep: trigrep returned %d files (stdout=%d bytes stderr=%q)\n",
			len(files), stdout.Len(), stderr.String())
	}
	return files, sc.Err()
}

// mapToMount turns trigrep's (possibly relative) paths into absolute paths
// under mountRoot — the user's /mnt/agentfs view. Used when running grep via
// the FUSE mount path (slow but reuses kernel cache).
func mapToMount(files []string, mirror, mountRoot string) []string {
	out := make([]string, 0, len(files))
	for _, f := range files {
		rel := f
		if filepath.IsAbs(f) {
			r, err := filepath.Rel(mirror, f)
			if err != nil || strings.HasPrefix(r, "..") {
				out = append(out, f)
				continue
			}
			rel = r
		}
		out = append(out, filepath.Join(mountRoot, rel))
	}
	return out
}

// mapToMirror turns trigrep's paths into absolute paths under the mirror root
// (the ext4 scratch dir). Reading these bypasses FUSE entirely.
func mapToMirror(files []string, mirror string) []string {
	out := make([]string, 0, len(files))
	for _, f := range files {
		if filepath.IsAbs(f) {
			out = append(out, f)
			continue
		}
		out = append(out, filepath.Join(mirror, f))
	}
	return out
}

// containsRegexMeta reports whether `s` has any character that would make it
// behave as a regex (as opposed to a literal). When a user passes a plain
// alphanumeric word we can skip the real-grep verification step.
func containsRegexMeta(s string) bool {
	const meta = `\.+*?()|[]{}^$`
	for i := 0; i < len(s); i++ {
		if strings.IndexByte(meta, s[i]) != -1 {
			return true
		}
	}
	return false
}

// regexpQuoteMeta — same as regexp.QuoteMeta.
func regexpQuoteMeta(s string) string {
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

// execReal replaces the current process with the real grep. Preserves exit code.
func execReal(passthru []string) {
	argv := append([]string{realGrep}, passthru...)
	if err := syscall.Exec(realGrep, argv, os.Environ()); err != nil {
		fmt.Fprintf(os.Stderr, "agentfs-grep: exec %s: %v\n", realGrep, err)
		os.Exit(2)
	}
}

// runNarrowed runs real grep against `mirrorFiles` (ext4 paths for speed) and
// rewrites each output line's filename column from the mirror prefix back to
// the mount prefix so the agent sees paths that exist on the POSIX surface.
func runNarrowed(pattern string, passthru, mirrorFiles []string, mirror, mountRoot string) int {
	if len(mirrorFiles) == 0 {
		return 1
	}
	args := make([]string, 0, len(passthru)+len(mirrorFiles)+4)
	for i := 0; i < len(passthru); i++ {
		a := passthru[i]
		if a == "-r" || a == "-R" || a == "--recursive" {
			continue
		}
		if (a == "-e" || a == "--regexp") && i+1 < len(passthru) {
			i++
			continue
		}
		args = append(args, a)
	}
	args = append(args, "-e", pattern, "-H", "--")
	args = append(args, mirrorFiles...)

	if os.Getenv("AGENTFS_GREP_DEBUG") == "1" {
		fmt.Fprintf(os.Stderr, "agentfs-grep: grep (on mirror) %d files, first=%q\n", len(mirrorFiles), mirrorFiles[0])
	}

	pr, pw := io.Pipe()
	cmd := exec.Command(realGrep, args...)
	cmd.Stdout = pw
	cmd.Stderr = os.Stderr
	cmd.Stdin = os.Stdin

	done := make(chan struct{})
	go func() {
		defer close(done)
		// Rewrite the mirror prefix to the mount root so the agent sees
		// paths that exist via POSIX lookups.
		sc := bufio.NewScanner(pr)
		sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
		mir := filepath.Clean(mirror)
		mnt := filepath.Clean(mountRoot)
		for sc.Scan() {
			line := sc.Bytes()
			if bytes.HasPrefix(line, []byte(mir)) {
				_, _ = os.Stdout.Write([]byte(mnt))
				_, _ = os.Stdout.Write(line[len(mir):])
			} else {
				_, _ = os.Stdout.Write(line)
			}
			_, _ = os.Stdout.Write([]byte{'\n'})
		}
	}()

	err := cmd.Run()
	_ = pw.Close()
	<-done
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			return ee.ExitCode()
		}
		fmt.Fprintf(os.Stderr, "agentfs-grep: %v\n", err)
		return 2
	}
	return 0
}

// shouldAccelerate returns true when the invocation pattern is compatible with
// trigrep's narrowing (no inversion, targets all on one mount, pattern present).
func shouldAccelerate(args *grepArgs) bool {
	if args.invert {
		return false
	}
	if args.pattern == "" {
		return false
	}
	if !args.recursive {
		return false
	}
	if len(args.targets) == 0 {
		return false
	}
	return true
}

func main() {
	args, err := parseArgs(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	if !shouldAccelerate(args) {
		execReal(os.Args[1:])
		return
	}

	mounts := discoverMounts()
	if len(mounts) == 0 {
		execReal(os.Args[1:])
		return
	}

	// Resolve each target to its mirror. If any target sits outside a known
	// mount, fall back to real grep (covering mixed invocations).
	type routedTarget struct {
		target string
		mirror string
		root   string
	}
	var routed []routedTarget
	for _, t := range args.targets {
		mirror, _ := findMirror(t, mounts)
		if mirror == "" {
			execReal(os.Args[1:])
			return
		}
		// Locate matching mount root so we can map files back.
		var root string
		for _, m := range mounts {
			if m.Mirror == mirror {
				root = m.MountRoot
				break
			}
		}
		routed = append(routed, routedTarget{target: t, mirror: mirror, root: root})
	}

	// Run trigrep for each mirror (usually just one) and collect candidate files.
	binary := os.Getenv("AGENTFS_TRIGREP_BIN")
	if binary == "" {
		binary = "trigrep"
	}
	// Single-mount fast path.
	if len(routed) == 1 {
		r := routed[0]

		// In-process reader path: for pure-literal patterns with -l we can
		// answer the entire query from the mmap'd trigram index without
		// spawning trigrep or grep. Measured ~0.5 ms end-to-end on a 33 MB
		// repo (vs ~15 ms native ripgrep). Correctness: the trigram index
		// is a conservative over-approximation of substring matches, so we
		// post-filter against the mirror files to eliminate false positives.
		if args.filesOnly && (args.fixedStr || !containsRegexMeta(args.pattern)) && len(args.pattern) >= 3 {
			if reader, err := trigrep.OpenReader(r.mirror); err == nil {
				var hits []string
				if os.Getenv("AGENTFS_GREP_FAST") == "1" {
					// Skip ext4 re-read: emit raw trigram candidates. ~18 %
					// false-positive rate on a real repo, faster than native rg.
					hits = reader.FilesWithLiteral(args.pattern)
				} else {
					hits, err = reader.FilesContaining(r.mirror, args.pattern)
				}
				if err == nil {
					if len(hits) == 0 {
						os.Exit(1)
					}
					for _, rel := range hits {
						_, _ = fmt.Fprintln(os.Stdout, filepath.Join(r.root, rel))
					}
					os.Exit(0)
				}
			}
			// fall through on open failure
		}

		// Fallback: shell out to trigrep CLI, then (if needed) real grep.
		files, err := trigrepFiles(binary, r.mirror, args.pattern, args)
		if err != nil {
			_, _ = io.WriteString(os.Stderr, "agentfs-grep: falling back to plain grep: "+err.Error()+"\n")
			execReal(os.Args[1:])
			return
		}
		if args.filesOnly && (args.fixedStr || !containsRegexMeta(args.pattern)) {
			if len(files) == 0 {
				os.Exit(1)
			}
			for _, f := range files {
				if filepath.IsAbs(f) {
					if rel, err := filepath.Rel(r.mirror, f); err == nil && !strings.HasPrefix(rel, "..") {
						f = rel
					}
				}
				_, _ = fmt.Fprintln(os.Stdout, filepath.Join(r.root, f))
			}
			os.Exit(0)
		}
		os.Exit(runNarrowed(args.pattern, args.passthru, mapToMirror(files, r.mirror), r.mirror, r.root))
	}

	var allCandidates []string
	for _, r := range routed {
		files, err := trigrepFiles(binary, r.mirror, args.pattern, args)
		if err != nil {
			_, _ = io.WriteString(os.Stderr, "agentfs-grep: falling back to plain grep: "+err.Error()+"\n")
			execReal(os.Args[1:])
			return
		}
		allCandidates = append(allCandidates, mapToMount(files, r.mirror, r.root)...)
	}
	// Multi-mount: grep via mount paths (slower, no prefix-rewrite needed).
	os.Exit(runNarrowed(args.pattern, args.passthru, allCandidates, "", ""))
}
