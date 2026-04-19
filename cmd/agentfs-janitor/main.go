// agentfs-janitor coordinates per-pod branch commits on a shared AgentFS
// mount. One replica holds a Redis leader lock; others stay idle. See
// pkg/janitor/janitor.go for the protocol details.
//
// Build: go build ./cmd/agentfs-janitor
// Run:   agentfs-janitor --config /etc/agentfs/config.yaml
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"gopkg.in/yaml.v3"

	"github.com/IndentiaPlatform/AgentFS/internal/config"
	"github.com/IndentiaPlatform/AgentFS/pkg/janitor"
)

// janitorConfig is a small YAML sidecar loaded from --config. Kept separate
// from the main agentfs config so deployments can share the main config and
// layer on a per-janitor one.
type janitorConfig struct {
	Interval     string `yaml:"interval"`
	LeaseTTL     string `yaml:"lease_ttl"`
	GCInterval   string `yaml:"gc_interval"`   // e.g. "30m"; empty = default 30m, "0" disables
	GCAggressive bool   `yaml:"gc_aggressive"` // run `git gc` always (vs --auto)
	Repos        []struct {
		Path           string   `yaml:"path"`
		Remote         string   `yaml:"remote"`
		MainBranch     string   `yaml:"main_branch"`
		MergeBranches  []string `yaml:"merge_branches"`
		PushAfterMerge bool     `yaml:"push_after_merge"`
	} `yaml:"repos"`
}

func main() {
	var (
		cfgPath    = flag.String("config", "", "main agentfs config.yaml (for Redis connection)")
		janCfgPath = flag.String("janitor-config", "", "janitor-specific yaml with repos/interval")
	)
	flag.Parse()

	cfg, err := loadCfg(*cfgPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}
	if cfg.VectorStore.Backend != "redis" {
		log.Fatalf("janitor requires vectorstore.backend=redis, got %q", cfg.VectorStore.Backend)
	}

	var jc janitorConfig
	if *janCfgPath != "" {
		raw, err := os.ReadFile(*janCfgPath)
		if err != nil {
			log.Fatalf("read janitor config: %v", err)
		}
		if err := yaml.Unmarshal(raw, &jc); err != nil {
			log.Fatalf("parse janitor config: %v", err)
		}
	}
	if len(jc.Repos) == 0 {
		log.Fatalf("at least one repo must be configured in --janitor-config")
	}

	interval, _ := time.ParseDuration(jc.Interval)
	lease, _ := time.ParseDuration(jc.LeaseTTL)
	// gc_interval: "" → default (30m); "0" → -1 (disabled, since 0 collides
	// with "use the default" inside janitor.New)
	var gcInterval time.Duration
	switch jc.GCInterval {
	case "":
		gcInterval = 0 // janitor.New applies its own default
	case "0", "0s", "off", "disabled":
		gcInterval = -1
	default:
		gcInterval, _ = time.ParseDuration(jc.GCInterval)
	}

	repos := make([]janitor.RepoConfig, 0, len(jc.Repos))
	for _, r := range jc.Repos {
		repos = append(repos, janitor.RepoConfig{
			Path:           r.Path,
			Remote:         r.Remote,
			MainBranch:     r.MainBranch,
			MergeBranches:  r.MergeBranches,
			PushAfterMerge: r.PushAfterMerge,
		})
	}

	rc := redis.NewClient(&redis.Options{
		Addr:     cfg.VectorStore.Redis.Addr,
		Password: cfg.VectorStore.Redis.Password,
		DB:       cfg.VectorStore.Redis.DB,
	})
	defer func() { _ = rc.Close() }()

	j, err := janitor.New(janitor.Config{
		Redis:        rc,
		Interval:     interval,
		LeaseTTL:     lease,
		GCInterval:   gcInterval,
		GCAggressive: jc.GCAggressive,
		Repos:        repos,
	})
	if err != nil {
		log.Fatalf("janitor: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		log.Println("shutting down")
		cancel()
	}()

	if err := j.Run(ctx); err != nil && err != context.Canceled {
		log.Fatalf("janitor run: %v", err)
	}
}

func loadCfg(p string) (*config.Config, error) {
	if p != "" {
		return config.Load(p)
	}
	return config.LoadDefault()
}
