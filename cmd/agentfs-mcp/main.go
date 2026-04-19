// agentfs-mcp is an MCP server exposing AgentFS search capabilities. Runs
// standalone (no FUSE dependency) and maintains its own trigrep indexer
// consuming the shared Redis change-stream. A typical deployment pairs one
// agentfs-mcp pod next to an agentfs-mount pod in the same namespace.
//
// Build: go build ./cmd/agentfs-mcp
// Run:   agentfs-mcp --config /etc/agentfs/config.yaml
//
// Transport: stdio (default — for Claude Desktop / Cursor integration).
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/mark3labs/mcp-go/server"

	"github.com/IndentiaPlatform/AgentFS/internal/config"
	agentfsmcp "github.com/IndentiaPlatform/AgentFS/pkg/mcp"
	"github.com/IndentiaPlatform/AgentFS/pkg/trigrep"
	"github.com/IndentiaPlatform/AgentFS/pkg/vectorstore"
)

func main() {
	var cfgPath = flag.String("config", "", "path to config.yaml")
	flag.Parse()

	cfg, err := loadCfg(*cfgPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	if cfg.VectorStore.Backend != "redis" {
		log.Fatalf("agentfs-mcp requires vectorstore.backend=redis, got %q", cfg.VectorStore.Backend)
	}
	if !cfg.Trigrep.Enabled {
		log.Fatalf("agentfs-mcp requires trigrep.enabled=true in the config")
	}

	store, err := vectorstore.NewRedisAdapter(vectorstore.RedisConfig{
		Addr:           cfg.VectorStore.Redis.Addr,
		Password:       cfg.VectorStore.Redis.Password,
		DB:             cfg.VectorStore.Redis.DB,
		Dimension:      1, // we never embed from the MCP pod
		DisableFTIndex: true,
	})
	if err != nil {
		log.Fatalf("redis: %v", err)
	}
	defer func() { _ = store.Close() }()

	srcDir := cfg.Trigrep.SourceDir
	if srcDir == "" && cfg.FUSE.CacheDir != "" {
		srcDir = filepath.Join(cfg.FUSE.CacheDir, "trigrep-src")
	}
	if srcDir == "" {
		log.Fatalf("trigrep.source_dir or fuse.cache_dir required")
	}

	idx, err := trigrep.New(trigrep.IndexerConfig{
		Redis:         store.Client(),
		ChangesStream: store.ChangesStream(),
		KeyPrefix:     store.KeyPrefix(),
		SourceDir:     srcDir,
		IndexBinary:   cfg.Trigrep.Binary,
		DebounceWait:  time.Duration(cfg.Trigrep.DebounceWaitMS) * time.Millisecond,
		DebounceMax:   cfg.Trigrep.DebounceMaxEvents,
	})
	if err != nil {
		log.Fatalf("trigrep indexer: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		if err := idx.Run(ctx); err != nil && err != context.Canceled {
			log.Printf("indexer exited: %v", err)
		}
	}()

	// Build MCP server + register the tool.
	mcpSrv := server.NewMCPServer(
		"agentfs",
		"0.1.0",
		server.WithToolCapabilities(true),
	)
	tool := &agentfsmcp.TrigrepTool{Indexer: idx}
	tool.Register(mcpSrv)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() { <-sig; cancel() }()

	log.Printf("agentfs-mcp stdio server starting (source_dir=%s)", srcDir)
	if err := server.ServeStdio(mcpSrv); err != nil {
		log.Fatalf("mcp server: %v", err)
	}
}

func loadCfg(p string) (*config.Config, error) {
	if p != "" {
		return config.Load(p)
	}
	return config.LoadDefault()
}
