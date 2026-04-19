// agentfs-indexer consumes the Redis change-stream and pushes writes to Cortex.
//
// Build: go build ./cmd/agentfs-indexer
// Run:   agentfs-indexer --config ~/.agentfs/config.yaml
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

	"github.com/IndentiaPlatform/AgentFS/internal/config"
	"github.com/IndentiaPlatform/AgentFS/pkg/indexer"
)

func main() {
	var (
		cfgPath = flag.String("config", "", "path to config.yaml")
	)
	flag.Parse()

	cfg, err := loadCfg(*cfgPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	if cfg.VectorStore.Backend != "redis" {
		log.Fatalf("indexer requires vectorstore.backend=redis, got %q", cfg.VectorStore.Backend)
	}
	if cfg.Indexer.CortexURL == "" || cfg.Indexer.SpaceID == "" {
		log.Fatalf("indexer.cortex_url and indexer.space_id are required in config")
	}

	rc := redis.NewClient(&redis.Options{
		Addr:     cfg.VectorStore.Redis.Addr,
		Password: cfg.VectorStore.Redis.Password,
		DB:       cfg.VectorStore.Redis.DB,
	})
	defer func() { _ = rc.Close() }()

	debounce := time.Duration(cfg.Indexer.DebounceMS) * time.Millisecond
	if debounce <= 0 {
		debounce = 2 * time.Second
	}

	ix, err := indexer.New(indexer.Config{
		Redis:        rc,
		CortexURL:    cfg.Indexer.CortexURL,
		CortexAPIKey: cfg.Indexer.CortexAPIKey,
		SpaceID:      cfg.Indexer.SpaceID,
		Debounce:     debounce,
	})
	if err != nil {
		log.Fatalf("indexer: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		log.Println("shutting down")
		cancel()
	}()

	log.Printf("indexer started: stream=agentfs:changes → %s (space=%s)", cfg.Indexer.CortexURL, cfg.Indexer.SpaceID)
	if err := ix.Run(ctx); err != nil && err != context.Canceled {
		log.Fatalf("indexer run: %v", err)
	}
}

func loadCfg(p string) (*config.Config, error) {
	if p != "" {
		return config.Load(p)
	}
	return config.LoadDefault()
}
