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
	"strings"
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

	ctx, cancel := context.WithCancel(context.Background())
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		log.Println("shutting down")
		cancel()
	}()

	tenants := tenantsFromEnvOrConfig(os.Getenv("AGENTFS_REDIS_TENANTS"), cfg.VectorStore.Redis.Tenant)
	errCh := make(chan error, len(tenants))
	for _, tenant := range tenants {
		tenant := tenant
		keyPrefix := redisKeyPrefix(tenant)
		ix, err := indexer.New(indexer.Config{
			Redis:            rc,
			CortexURL:        cfg.Indexer.CortexURL,
			CortexAPIKey:     cfg.Indexer.CortexAPIKey,
			CortexAPIKeyFile: cfg.Indexer.CortexAPIKeyFile,
			SpaceID:          cfg.Indexer.SpaceID,
			Debounce:         debounce,
			ChangesStream:    keyPrefix + "changes",
			FileKeyPrefix:    keyPrefix + "file:",
			ChunksSetPrefix:  keyPrefix + "chunks:",
			ChunkKeyPrefix:   keyPrefix + "chunk:",
		})
		if err != nil {
			log.Fatalf("indexer tenant %q: %v", tenant, err)
		}
		go func() {
			log.Printf("indexer started: tenant=%q stream=%schanges → %s (space=%s)", tenant, keyPrefix, cfg.Indexer.CortexURL, cfg.Indexer.SpaceID)
			if err := ix.Run(ctx); err != nil && err != context.Canceled {
				errCh <- err
			}
		}()
	}

	select {
	case err := <-errCh:
		log.Fatalf("indexer run: %v", err)
	case <-ctx.Done():
	}
}

func loadCfg(p string) (*config.Config, error) {
	if p != "" {
		return config.Load(p)
	}
	return config.LoadDefault()
}

func redisKeyPrefix(tenant string) string {
	tenant = strings.Trim(strings.TrimSpace(tenant), ":")
	if tenant == "" {
		return "agentfs:"
	}
	return "agentfs:" + tenant + ":"
}

func tenantsFromEnvOrConfig(raw string, configured string) []string {
	if strings.TrimSpace(raw) == "" {
		return []string{strings.Trim(strings.TrimSpace(configured), ":")}
	}
	seen := make(map[string]struct{})
	out := make([]string, 0)
	for _, part := range strings.Split(raw, ",") {
		tenant := strings.Trim(strings.TrimSpace(part), ":")
		if _, ok := seen[tenant]; ok {
			continue
		}
		seen[tenant] = struct{}{}
		out = append(out, tenant)
	}
	if len(out) == 0 {
		return []string{strings.Trim(strings.TrimSpace(configured), ":")}
	}
	return out
}
