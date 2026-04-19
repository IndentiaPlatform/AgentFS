// Package janitor runs periodic git fetch/merge/push coordination across
// multiple agent-pods that share the same AgentFS-mounted workspace.
//
// Model:
//   - N pods write to branch-per-pod on the same mount.
//   - One janitor pod per workspace wakes up every Interval, acquires a
//     Redis leader lock, runs git fetch + merge --ff-only + push on each
//     configured repo, then releases the lock.
//   - Multiple janitor replicas are safe: only the leader acts, the others
//     nap until the lock TTL expires.
//
// Conflict policy: --ff-only only. Non-fast-forward merges are logged and
// skipped; resolving them is a human / LLM decision.
package janitor

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Config drives the janitor loop.
type Config struct {
	Redis    *redis.Client
	LockKey  string        // e.g. "agentfs:janitor:leader"; default appended with instance id
	Interval time.Duration // wake-up cadence (default 60s)
	LeaseTTL time.Duration // leader-lock TTL (default 90s)

	// GCInterval gates how often `git gc` runs per repo. Loose-object cleanup
	// is the single biggest win for `git checkout` / `git worktree add` on
	// AgentFS: 1102 loose blobs are 1102 separate FUSE round-trips at checkout
	// time, while one packfile is one mmap. Default 30m. Set to 0 to disable.
	GCInterval time.Duration

	// GCAggressive runs `git gc` (always) instead of `git gc --auto` (which
	// only packs above gc.auto threshold, default 6700 loose objects).
	// Recommended true for agent workspaces — they commit small things often.
	GCAggressive bool

	// Repos is the list of workspaces this janitor manages. Each entry is a
	// filesystem path to a git repo (typically inside a mounted AgentFS).
	Repos []RepoConfig

	// Instance identifies this replica in logs. Defaults to a random hex string.
	Instance string
}

// RepoConfig describes a single repository the janitor tends.
type RepoConfig struct {
	Path       string // on-disk path to the repo
	Remote     string // remote name (default "origin")
	MainBranch string // branch to fast-forward + push (default "main")
	// MergeBranches lists branch patterns whose tips should be merged into
	// MainBranch. Exact match + simple "prefix/*" glob. Empty = no merging.
	MergeBranches []string
	// PushAfterMerge pushes main after a successful merge (default true).
	PushAfterMerge bool
}

// Janitor runs the coordination loop.
type Janitor struct {
	cfg Config

	mu          sync.Mutex
	leaderToken string // non-empty when we hold the lock
}

// New returns a Janitor. Validation errors surface here so the binary can fail fast.
func New(cfg Config) (*Janitor, error) {
	if cfg.Redis == nil {
		return nil, errors.New("janitor: Redis client required")
	}
	if len(cfg.Repos) == 0 {
		return nil, errors.New("janitor: at least one repo must be configured")
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 60 * time.Second
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 90 * time.Second
	}
	if cfg.LockKey == "" {
		cfg.LockKey = "agentfs:janitor:leader"
	}
	if cfg.GCInterval < 0 {
		cfg.GCInterval = 0
	} else if cfg.GCInterval == 0 {
		cfg.GCInterval = 30 * time.Minute
	}
	if cfg.Instance == "" {
		buf := make([]byte, 6)
		_, _ = rand.Read(buf)
		cfg.Instance = hex.EncodeToString(buf)
	}
	// Per-repo defaults.
	for i := range cfg.Repos {
		r := &cfg.Repos[i]
		if r.Remote == "" {
			r.Remote = "origin"
		}
		if r.MainBranch == "" {
			r.MainBranch = "main"
		}
	}
	return &Janitor{cfg: cfg}, nil
}

// Run loops until ctx is cancelled.
func (j *Janitor) Run(ctx context.Context) error {
	log.Printf("janitor[%s] started: %d repo(s), interval=%s, lease=%s",
		j.cfg.Instance, len(j.cfg.Repos), j.cfg.Interval, j.cfg.LeaseTTL)
	t := time.NewTicker(j.cfg.Interval)
	defer t.Stop()

	// Fire once immediately.
	j.tick(ctx)

	for {
		select {
		case <-ctx.Done():
			j.releaseLock(context.Background())
			return ctx.Err()
		case <-t.C:
			j.tick(ctx)
		}
	}
}

// tick is one iteration: try leader-lock, if acquired process all repos, release.
func (j *Janitor) tick(ctx context.Context) {
	acquired, err := j.acquireLock(ctx)
	if err != nil {
		log.Printf("janitor[%s] lock error: %v", j.cfg.Instance, err)
		return
	}
	if !acquired {
		// Another replica is leader — silently skip.
		return
	}
	defer j.releaseLock(ctx)

	for _, repo := range j.cfg.Repos {
		if err := j.processRepo(ctx, repo); err != nil {
			log.Printf("janitor[%s] %s: %v", j.cfg.Instance, repo.Path, err)
		}
		if j.cfg.GCInterval > 0 {
			if err := j.maybeGC(ctx, repo); err != nil {
				log.Printf("janitor[%s] %s: gc: %v", j.cfg.Instance, repo.Path, err)
			}
		}
	}
}

// maybeGC runs `git gc` on the repo iff GCInterval has elapsed since the last
// successful run on this repo. Coordination is via a Redis key with TTL =
// GCInterval, so multiple janitor replicas (or restarts of the same replica)
// won't double-pack the same repo. The key is per-repo path, not per-pod, so
// it's the workspace-level rate limiter.
func (j *Janitor) maybeGC(ctx context.Context, r RepoConfig) error {
	gcKey := "agentfs:janitor:gc:" + r.Path

	// SET NX claims the slot for GCInterval. If another replica already ran gc
	// recently, the key still exists and we skip.
	status, err := j.cfg.Redis.SetArgs(ctx, gcKey, j.cfg.Instance+":"+time.Now().UTC().Format(time.RFC3339), redis.SetArgs{
		Mode: "NX",
		TTL:  j.cfg.GCInterval,
	}).Result()
	if err == redis.Nil {
		return nil
	}
	if err != nil {
		return fmt.Errorf("set gc key nx: %w", err)
	}
	if status != "OK" {
		return nil // recently gc'd by someone (us or another replica)
	}

	args := []string{"gc", "--quiet"}
	if !j.cfg.GCAggressive {
		args = append(args, "--auto")
	}

	start := time.Now()
	if _, err := git(ctx, r.Path, args...); err != nil {
		// Don't keep the rate-limit slot reserved if gc itself failed —
		// drop it so the next tick can retry.
		_ = j.cfg.Redis.Del(ctx, gcKey).Err()
		return fmt.Errorf("git gc: %w", err)
	}
	log.Printf("janitor[%s] %s: gc done in %s (mode=%s)",
		j.cfg.Instance, r.Path, time.Since(start).Round(time.Millisecond),
		gcMode(j.cfg.GCAggressive))
	return nil
}

func gcMode(aggressive bool) string {
	if aggressive {
		return "always"
	}
	return "--auto"
}

// acquireLock attempts to become the leader via SET NX EX.
func (j *Janitor) acquireLock(ctx context.Context) (bool, error) {
	token := newToken()
	status, err := j.cfg.Redis.SetArgs(ctx, j.cfg.LockKey, token, redis.SetArgs{
		Mode: "NX",
		TTL:  j.cfg.LeaseTTL,
	}).Result()
	if err == redis.Nil {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if status != "OK" {
		return false, nil
	}
	j.mu.Lock()
	j.leaderToken = token
	j.mu.Unlock()
	return true, nil
}

// releaseLock drops the lock (CAS on token so we never release someone else's lease).
func (j *Janitor) releaseLock(ctx context.Context) {
	j.mu.Lock()
	token := j.leaderToken
	j.leaderToken = ""
	j.mu.Unlock()
	if token == "" {
		return
	}
	script := `if redis.call("GET", KEYS[1]) == ARGV[1] then return redis.call("DEL", KEYS[1]) else return 0 end`
	_ = j.cfg.Redis.Eval(ctx, script, []string{j.cfg.LockKey}, token).Err()
}

// processRepo runs the fetch/merge/push cycle for one repo.
func (j *Janitor) processRepo(ctx context.Context, r RepoConfig) error {
	if _, err := git(ctx, r.Path, "fetch", "--prune", r.Remote); err != nil {
		return fmt.Errorf("fetch: %w", err)
	}

	// Checkout main + ff from origin/main.
	if _, err := git(ctx, r.Path, "checkout", r.MainBranch); err != nil {
		// New repo without main? Try to create it tracking upstream.
		log.Printf("janitor[%s] %s: checkout %s failed, skipping: %v", j.cfg.Instance, r.Path, r.MainBranch, err)
		return nil
	}
	if _, err := git(ctx, r.Path, "merge", "--ff-only", r.Remote+"/"+r.MainBranch); err != nil {
		// Local diverged — bail to avoid nuking work.
		log.Printf("janitor[%s] %s: %s not fast-forward from %s/%s, skipping",
			j.cfg.Instance, r.Path, r.MainBranch, r.Remote, r.MainBranch)
		return nil
	}

	// Merge pod-branches into main.
	merged := 0
	if len(r.MergeBranches) > 0 {
		branches, err := j.branchesMatching(ctx, r.Path, r.Remote, r.MergeBranches)
		if err != nil {
			return fmt.Errorf("list branches: %w", err)
		}
		for _, b := range branches {
			if b == r.MainBranch || b == r.Remote+"/"+r.MainBranch {
				continue
			}
			if _, err := git(ctx, r.Path, "merge", "--ff-only", b); err != nil {
				log.Printf("janitor[%s] %s: %s not fast-forward, skipping", j.cfg.Instance, r.Path, b)
				continue
			}
			merged++
			log.Printf("janitor[%s] %s: merged %s into %s", j.cfg.Instance, r.Path, b, r.MainBranch)
		}
	}

	// Push.
	push := r.PushAfterMerge || (!r.PushAfterMerge && merged > 0)
	if push {
		if _, err := git(ctx, r.Path, "push", r.Remote, r.MainBranch); err != nil {
			return fmt.Errorf("push: %w", err)
		}
	}

	return nil
}

// branchesMatching resolves glob patterns against remote-tracking branches.
func (j *Janitor) branchesMatching(ctx context.Context, repoPath, remote string, patterns []string) ([]string, error) {
	out, err := git(ctx, repoPath, "for-each-ref", "--format=%(refname:short)", "refs/remotes/"+remote)
	if err != nil {
		return nil, err
	}
	var all []string
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		line = strings.TrimSpace(line)
		if line != "" {
			all = append(all, line)
		}
	}

	var matched []string
	for _, ref := range all {
		short := strings.TrimPrefix(ref, remote+"/")
		for _, p := range patterns {
			ok, _ := filepath.Match(p, short)
			if ok || short == p {
				matched = append(matched, ref)
				break
			}
		}
	}
	return matched, nil
}

// git runs `git -C <path> args...` and returns stdout.
func git(ctx context.Context, path string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", path}, args...)...)
	out, err := cmd.Output()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			return string(out), fmt.Errorf("git %s: %s (stderr: %s)", strings.Join(args, " "), err, strings.TrimSpace(string(ee.Stderr)))
		}
		return string(out), fmt.Errorf("git %s: %w", strings.Join(args, " "), err)
	}
	return string(out), nil
}

func newToken() string {
	buf := make([]byte, 16)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}
