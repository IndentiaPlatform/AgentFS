// agentfs-find is a drop-in `find` wrapper that answers queries against the
// ext4 scratch mirror (/var/cache/agentfs/<tenant>/trigrep-src/...) instead
// of the FUSE-backed mount. Output paths are rewritten back to the mount
// view so the agent sees paths that exist via POSIX.
//
// Why this wins: native `find /mnt/agentfs` issues a `stat()` per entry,
// each routed through FUSE → userspace → Redis/PathTree (~400 µs). On a
// 2771-file repo that's 1+ second. Running `find` on the ext4 mirror is
// ~20 ms — same as native find on any local ext4 tree.
//
// Compatibility: we never parse `find`'s predicates. We only inspect the
// leading positional args (the start paths); everything else is forwarded
// verbatim to /usr/bin/find. That means -name, -type, -size, -mtime,
// -exec, -print0, pruning, etc. all Just Work.
//
// Installation:
//
//	ln -sf /usr/local/bin/agentfs-find /usr/local/bin/find
//	export AGENTFS_GREP_MOUNTS=/mnt/agentfs=/var/cache/agentfs/trigrep-src
//
// (The env var is shared with agentfs-grep — same mapping.)
package main

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
)

const realFind = "/usr/bin/find"

type mountMap struct {
	MountRoot string
	Mirror    string
}

func discoverMounts() []mountMap {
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
	cacheRoot := "/var/cache/agentfs"
	entries, _ := os.ReadDir(cacheRoot)
	var out []mountMap
	for _, e := range entries {
		mirror := filepath.Join(cacheRoot, e.Name(), "trigrep-src")
		if _, err := os.Stat(filepath.Join(mirror, ".trigrep")); err == nil {
			out = append(out, mountMap{MountRoot: "/mnt/" + e.Name(), Mirror: mirror})
		}
	}
	return out
}

// splitArgs partitions `find` argv into (start-paths, rest). find's CLI grammar:
// everything before the first predicate (starts with `-`, `!`, `(`) is a start
// path. `find -name foo` has no start path (defaults to "."). We replicate
// that behaviour faithfully so we don't mangle exotic invocations.
func splitArgs(raw []string) (starts, rest []string) {
	i := 0
	for i < len(raw) {
		a := raw[i]
		if strings.HasPrefix(a, "-") || a == "!" || a == "(" || a == ")" {
			break
		}
		starts = append(starts, a)
		i++
	}
	rest = raw[i:]
	if len(starts) == 0 {
		starts = []string{"."}
	}
	return starts, rest
}

// routeStarts attempts to map every start path to the mirror. Returns the
// rewritten list + the single mount-root we observed (multi-mount queries
// fall back to real find because path-rewrite becomes ambiguous). Returns
// (nil, "", "", false) when no acceleration is possible.
func routeStarts(starts []string, mounts []mountMap) (mirrored []string, mirror, mountRoot string, ok bool) {
	var seenMirror, seenRoot string
	for _, s := range starts {
		abs, err := filepath.Abs(s)
		if err != nil {
			return nil, "", "", false
		}
		var m *mountMap
		for i := range mounts {
			root := filepath.Clean(mounts[i].MountRoot)
			if abs == root || strings.HasPrefix(abs, root+"/") {
				m = &mounts[i]
				break
			}
		}
		if m == nil {
			return nil, "", "", false
		}
		if seenMirror != "" && seenMirror != m.Mirror {
			return nil, "", "", false
		}
		seenMirror = m.Mirror
		seenRoot = m.MountRoot
		rel, _ := filepath.Rel(m.MountRoot, abs)
		if rel == "." {
			mirrored = append(mirrored, m.Mirror)
		} else {
			mirrored = append(mirrored, filepath.Join(m.Mirror, rel))
		}
	}
	return mirrored, seenMirror, seenRoot, true
}

// execReal replaces the process with the real find on argv mismatch / opt-out.
func execReal(argv []string) {
	all := append([]string{realFind}, argv...)
	if err := syscall.Exec(realFind, all, os.Environ()); err != nil {
		fmt.Fprintf(os.Stderr, "agentfs-find: exec %s: %v\n", realFind, err)
		os.Exit(2)
	}
}

// runRewrite spawns real find on `argv` and rewrites each output path from
// the mirror prefix back to the mount root. Handles -print (default) and
// -print0 (NUL-separated) by detecting a single NUL in the first read
// chunk; regular text otherwise.
func runRewrite(argv []string, mirror, mountRoot string) int {
	pr, pw := io.Pipe()
	cmd := exec.Command(realFind, argv...)
	cmd.Stdout = pw
	cmd.Stderr = os.Stderr
	cmd.Stdin = os.Stdin

	done := make(chan struct{})
	mir := []byte(filepath.Clean(mirror))
	mnt := []byte(filepath.Clean(mountRoot))

	useNul := false
	for _, a := range argv {
		if a == "-print0" || a == "-fprint0" {
			useNul = true
			break
		}
	}

	go func() {
		defer close(done)
		br := bufio.NewReaderSize(pr, 64*1024)
		sep := byte('\n')
		if useNul {
			sep = 0
		}
		out := bufio.NewWriterSize(os.Stdout, 64*1024)
		defer func() { _ = out.Flush() }()
		for {
			chunk, err := br.ReadBytes(sep)
			if len(chunk) > 0 {
				// Strip the terminator, rewrite, re-append.
				term := byte(0)
				if chunk[len(chunk)-1] == sep {
					term = sep
					chunk = chunk[:len(chunk)-1]
				}
				if bytes.HasPrefix(chunk, mir) {
					_, _ = out.Write(mnt)
					_, _ = out.Write(chunk[len(mir):])
				} else {
					_, _ = out.Write(chunk)
				}
				if term != 0 {
					_ = out.WriteByte(term)
				}
			}
			if err != nil {
				return
			}
		}
	}()

	err := cmd.Run()
	_ = pw.Close()
	<-done
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			return ee.ExitCode()
		}
		fmt.Fprintf(os.Stderr, "agentfs-find: %v\n", err)
		return 2
	}
	return 0
}

func main() {
	// find takes a handful of global options before the start paths
	// (-H, -L, -P, -D debug, -O level). We pass those through unchanged,
	// splitting them off the front of argv.
	argv := os.Args[1:]
	prefix := 0
	for prefix < len(argv) {
		a := argv[prefix]
		switch {
		case a == "-H", a == "-L", a == "-P":
			prefix++
		case a == "-D":
			prefix += 2
		case strings.HasPrefix(a, "-O"):
			prefix++
		default:
			goto done
		}
	}
done:
	globalOpts := argv[:prefix]
	rest := argv[prefix:]

	starts, predicates := splitArgs(rest)

	mounts := discoverMounts()
	if len(mounts) == 0 {
		execReal(os.Args[1:])
		return
	}

	mirrored, mirror, mountRoot, ok := routeStarts(starts, mounts)
	if !ok {
		execReal(os.Args[1:])
		return
	}

	// Rebuild the real-find argv: [global-opts...] [mirrored-starts...] [predicates...]
	newArgv := make([]string, 0, len(globalOpts)+len(mirrored)+len(predicates))
	newArgv = append(newArgv, globalOpts...)
	newArgv = append(newArgv, mirrored...)
	newArgv = append(newArgv, predicates...)

	os.Exit(runRewrite(newArgv, mirror, mountRoot))
}
