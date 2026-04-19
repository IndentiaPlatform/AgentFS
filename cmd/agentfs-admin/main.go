package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/spf13/cobra"

	"github.com/IndentiaPlatform/AgentFS/internal/config"
	"github.com/IndentiaPlatform/AgentFS/pkg/embedding"
	"github.com/IndentiaPlatform/AgentFS/pkg/vectorstore"
	"github.com/IndentiaPlatform/AgentFS/pkg/vfs"
)

var configPath string

var rootCmd = &cobra.Command{
	Use:   "agentfs-admin",
	Short: "IndentiaAgentFS administration tool",
	Long:  `Administrative commands for AgentFS (IndentiaAgentFS — agent-scale virtual filesystem)`,
}

var initCmd = &cobra.Command{
	Use:   "init",
	Short: "Initialize AgentFS - create empty PathTree with root node",
	Long: `Initialize the AgentFS knowledge base by creating an empty PathTree
with a root node in the vector database. Run this once before using agentfs commands.`,
	RunE: func(cmd *cobra.Command, args []string) error {
		cfg, err := loadConfig()
		if err != nil {
			return fmt.Errorf("failed to load config: %w", err)
		}

		embedder, err := embedding.NewFromConfig(cfg)
		if err != nil {
			return err
		}

		store, err := vectorstore.NewFromConfig(cfg, embedder.Dimension())
		if err != nil {
			return err
		}

		tree := vfs.PathTree{
			Nodes: map[string]vfs.VirtualNode{
				"/": {
					Path:      "/",
					Name:      "/",
					IsDir:     true,
					Size:      0,
					ModTime:   time.Now(),
					VisibleTo: []string{"*"},
					Metadata:  make(map[string]string),
				},
			},
			Version: "1.0",
			Metadata: map[string]string{
				"embedding_model": cfg.Embedding.Provider + ":" + getEmbeddingModel(cfg),
				"created_at":      time.Now().Format(time.RFC3339),
			},
		}

		ctx := context.Background()
		if err := store.UpsertPathTree(ctx, tree); err != nil {
			return fmt.Errorf("failed to initialize PathTree: %w", err)
		}

		fmt.Println("AgentFS initialized successfully")
		fmt.Printf("  Backend: %s\n", cfg.VectorStore.Backend)
		fmt.Printf("  Target: %s\n", backendTarget(cfg))
		fmt.Printf("  Embedding: %s\n", tree.Metadata["embedding_model"])
		fmt.Println("\nYou can now use agentfs commands:")
		fmt.Println("  agentfs ls /")
		fmt.Println("  agentfs stat /")

		return nil
	},
}

func loadConfig() (*config.Config, error) {
	if configPath != "" {
		return config.Load(configPath)
	}
	return config.LoadDefault()
}

func backendTarget(cfg *config.Config) string {
	switch cfg.VectorStore.Backend {
	case "zilliz":
		return cfg.VectorStore.Zilliz.Collection
	case "milvus":
		return cfg.VectorStore.Milvus.Collection
	case "qdrant":
		return cfg.VectorStore.Qdrant.Collection
	case "sqlite":
		return cfg.VectorStore.SQLite.Path
	case "redis":
		return cfg.VectorStore.Redis.Addr
	default:
		return "unknown"
	}
}

func getEmbeddingModel(cfg *config.Config) string {
	switch cfg.Embedding.Provider {
	case "openai":
		return cfg.Embedding.OpenAI.Model
	case "cohere":
		return cfg.Embedding.Cohere.Model
	case "siliconflow":
		return cfg.Embedding.SiliconFlow.Model
	case "ollama":
		return cfg.Embedding.Ollama.Model
	default:
		return "unknown"
	}
}

func init() {
	rootCmd.PersistentFlags().StringVar(&configPath, "config", "", "path to config.yaml (defaults to $AGENTFS_CONFIG or ~/.agentfs/config.yaml)")
	rootCmd.AddCommand(initCmd)
}

func main() {
	if err := rootCmd.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
