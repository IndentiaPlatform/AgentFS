package config

import (
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// Config represents the AgentFS configuration
type Config struct {
	VectorStore struct {
		Backend string `yaml:"backend"` // "zilliz", "qdrant", or "sqlite"
		Zilliz  struct {
			Endpoint   string `yaml:"endpoint"`
			APIKey     string `yaml:"api_key"`
			Collection string `yaml:"collection"`
		} `yaml:"zilliz"`
		Milvus struct {
			Endpoint   string `yaml:"endpoint"`
			APIKey     string `yaml:"api_key"`
			Collection string `yaml:"collection"`
		} `yaml:"milvus"`
		Qdrant struct {
			Endpoint   string `yaml:"endpoint"`
			APIKey     string `yaml:"api_key"`
			Collection string `yaml:"collection"`
		} `yaml:"qdrant"`
		SQLite struct {
			Path string `yaml:"path"`
		} `yaml:"sqlite"`
		Redis struct {
			Addr     string `yaml:"addr"`     // e.g. "localhost:6379"
			Password string `yaml:"password"` // optional
			DB       int    `yaml:"db"`       // logical DB
			// Tenant isolates keys on a shared Redis: keys become
			// "agentfs:<tenant>:...". Empty → single-tenant "agentfs:...".
			// Used for per-project workspace isolation (one project = one tenant).
			Tenant string `yaml:"tenant"`
		} `yaml:"redis"`
	} `yaml:"vectorstore"`

	Embedding struct {
		Provider string `yaml:"provider"` // "openai", "cohere", "siliconflow", or "ollama"
		OpenAI   struct {
			APIKey  string `yaml:"api_key"`
			Model   string `yaml:"model"`
			BaseURL string `yaml:"base_url"`
		} `yaml:"openai"`
		Cohere struct {
			APIKey string `yaml:"api_key"`
			Model  string `yaml:"model"`
		} `yaml:"cohere"`
		SiliconFlow struct {
			APIKey string `yaml:"api_key"`
			Model  string `yaml:"model"`
		} `yaml:"siliconflow"`
		Ollama struct {
			BaseURL   string `yaml:"base_url"`
			Model     string `yaml:"model"`
			APIKey    string `yaml:"api_key"`
			Dimension int    `yaml:"dimension"` // required for Ollama since dimension varies by model
		} `yaml:"ollama"`
	} `yaml:"embedding"`

	ExternalStore struct {
		Backend string `yaml:"backend"` // "s3" or "local"
		S3      struct {
			Bucket string `yaml:"bucket"`
			Region string `yaml:"region"`
		} `yaml:"s3"`
		Local struct {
			Path string `yaml:"path"`
		} `yaml:"local"`
	} `yaml:"external_store"`

	Cache struct {
		Enabled   bool `yaml:"enabled"`
		MaxSizeMB int  `yaml:"max_size_mb"`
	} `yaml:"cache"`

	FUSE struct {
		Mountpoint string `yaml:"mountpoint"`
		AllowOther bool   `yaml:"allow_other"`
		// CacheDir enables the ext4-backed content cache. Designed for
		// Kubernetes emptyDir volumes: ephemeral, per-pod, node-local.
		// Leave empty to disable.
		CacheDir string `yaml:"cache_dir"`
		// CacheMaxMB caps the local cache size before LRU eviction. Default 2048.
		CacheMaxMB int `yaml:"cache_max_mb"`
		// AttrTimeoutSec is the kernel-side attr_timeout. Positive values let
		// the kernel cache stat() across calls (large win for ls/find). Default 1.
		AttrTimeoutSec int `yaml:"attr_timeout_sec"`
		// AutoCache lets the kernel reuse the page cache for repeat reads of
		// an unchanged file. When combined with CacheDir, repeated cat/grep on
		// the same file hits the kernel page cache with zero FUSE round-trips.
		// Default true.
		AutoCache *bool `yaml:"auto_cache"`
		// PrefetchGlobs lists path patterns to read into the local cache at
		// mount startup, in the background. Designed for `.git/objects/pack/*`:
		// the first git read of an unwarmed pack can be tens of MB through
		// Redis, while a pre-warmed read is local. Patterns are matched
		// against both the full path and the basename. Requires CacheDir.
		PrefetchGlobs []string `yaml:"prefetch_globs"`
	} `yaml:"fuse"`

	Trigrep struct {
		Enabled           bool   `yaml:"enabled"`
		Binary            string `yaml:"binary"`     // path to trigrep CLI; default: PATH lookup
		SourceDir         string `yaml:"source_dir"` // default: <fuse.cache_dir>/trigrep-src
		DebounceWaitMS    int    `yaml:"debounce_wait_ms"`
		DebounceMaxEvents int    `yaml:"debounce_max_events"`
	} `yaml:"trigrep"`

	Indexer struct {
		CortexURL        string `yaml:"cortex_url"`
		CortexAPIKey     string `yaml:"cortex_api_key"`
		CortexAPIKeyFile string `yaml:"cortex_api_key_file"`
		SpaceID          string `yaml:"space_id"`
		DebounceMS       int    `yaml:"debounce_ms"`
	} `yaml:"indexer"`
}

// Load loads configuration from file path
func Load(path string) (*Config, error) {
	// Read config file
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	if len(data) == 0 {
		return nil, fmt.Errorf("config file is empty")
	}

	// Parse YAML
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse config YAML: %w", err)
	}

	// Interpolate environment variables
	interpolateEnvVars(&cfg)

	// Validate
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return &cfg, nil
}

// LoadDefault loads config from default locations
func LoadDefault() (*Config, error) {
	// Check AGENTFS_CONFIG env var first
	if path := os.Getenv("AGENTFS_CONFIG"); path != "" {
		return Load(path)
	}

	// Try ~/.agentfs/config.yaml
	home, err := os.UserHomeDir()
	if err == nil {
		path := home + "/.agentfs/config.yaml"
		if _, err := os.Stat(path); err == nil {
			return Load(path)
		}
	}

	return nil, fmt.Errorf("no config file found - set AGENTFS_CONFIG or create ~/.agentfs/config.yaml")
}

// Validate checks configuration validity
func (c *Config) Validate() error {
	// Validate vectorstore backend
	switch c.VectorStore.Backend {
	case "zilliz", "milvus", "qdrant", "sqlite", "redis":
		// ok
	default:
		return fmt.Errorf("unsupported vectorstore backend: %s (must be 'zilliz', 'milvus', 'qdrant', 'sqlite', or 'redis')", c.VectorStore.Backend)
	}

	// Validate backend-specific config
	if c.VectorStore.Backend == "zilliz" {
		if c.VectorStore.Zilliz.Endpoint == "" {
			return fmt.Errorf("zilliz.endpoint is required")
		}
		if c.VectorStore.Zilliz.APIKey == "" {
			return fmt.Errorf("zilliz.api_key is required (set ZILLIZ_API_KEY)")
		}
		if c.VectorStore.Zilliz.Collection == "" {
			return fmt.Errorf("zilliz.collection is required")
		}
	}

	if c.VectorStore.Backend == "milvus" {
		if c.VectorStore.Milvus.Endpoint == "" {
			return fmt.Errorf("milvus.endpoint is required")
		}
		if c.VectorStore.Milvus.Collection == "" {
			return fmt.Errorf("milvus.collection is required")
		}
	}

	if c.VectorStore.Backend == "qdrant" {
		if c.VectorStore.Qdrant.Endpoint == "" {
			return fmt.Errorf("qdrant.endpoint is required")
		}
		if c.VectorStore.Qdrant.APIKey == "" {
			return fmt.Errorf("qdrant.api_key is required (set QDRANT_API_KEY)")
		}
		if c.VectorStore.Qdrant.Collection == "" {
			return fmt.Errorf("qdrant.collection is required")
		}
	}

	// SQLite: path defaults to ~/.agentfs/agentfs.db, no required fields

	if c.VectorStore.Backend == "redis" {
		if c.VectorStore.Redis.Addr == "" {
			return fmt.Errorf("redis.addr is required (e.g. 'localhost:6379')")
		}
	}

	// Validate embedding provider
	if c.Embedding.Provider != "openai" && c.Embedding.Provider != "cohere" && c.Embedding.Provider != "siliconflow" && c.Embedding.Provider != "ollama" {
		return fmt.Errorf("provider '%s' not supported (must be 'openai', 'cohere', 'siliconflow', or 'ollama')", c.Embedding.Provider)
	}

	// Validate embedding provider config
	if c.Embedding.Provider == "openai" {
		if c.Embedding.OpenAI.APIKey == "" {
			return fmt.Errorf("openai.api_key is required (set OPENAI_API_KEY)")
		}
		if c.Embedding.OpenAI.Model == "" {
			c.Embedding.OpenAI.Model = "text-embedding-3-small" // default
		}
	}

	if c.Embedding.Provider == "cohere" {
		if c.Embedding.Cohere.APIKey == "" {
			return fmt.Errorf("cohere.api_key is required (set COHERE_API_KEY)")
		}
		if c.Embedding.Cohere.Model == "" {
			c.Embedding.Cohere.Model = "embed-english-v3.0" // default
		}
	}

	if c.Embedding.Provider == "siliconflow" {
		if c.Embedding.SiliconFlow.APIKey == "" {
			return fmt.Errorf("siliconflow.api_key is required (set SILICONFLOW_API_KEY)")
		}
		if c.Embedding.SiliconFlow.Model == "" {
			c.Embedding.SiliconFlow.Model = "BAAI/bge-m3" // default
		}
	}

	if c.Embedding.Provider == "ollama" {
		if c.Embedding.Ollama.Model == "" {
			return fmt.Errorf("ollama.model is required")
		}
		if c.Embedding.Ollama.Dimension <= 0 {
			return fmt.Errorf("ollama.dimension is required (must be a positive integer, e.g., 4096 for nomic-embed-text)")
		}
		if c.Embedding.Ollama.BaseURL == "" {
			c.Embedding.Ollama.BaseURL = "http://localhost:11434"
		}
	}

	return nil
}

// interpolateEnvVars replaces ${VAR} with environment variable values
func interpolateEnvVars(cfg *Config) {
	// VectorStore
	cfg.VectorStore.Zilliz.Endpoint = expandEnv(cfg.VectorStore.Zilliz.Endpoint)
	cfg.VectorStore.Zilliz.APIKey = expandEnv(cfg.VectorStore.Zilliz.APIKey)
	cfg.VectorStore.Zilliz.Collection = expandEnv(cfg.VectorStore.Zilliz.Collection)

	cfg.VectorStore.Milvus.Endpoint = expandEnv(cfg.VectorStore.Milvus.Endpoint)
	cfg.VectorStore.Milvus.APIKey = expandEnv(cfg.VectorStore.Milvus.APIKey)
	cfg.VectorStore.Milvus.Collection = expandEnv(cfg.VectorStore.Milvus.Collection)

	cfg.VectorStore.Qdrant.Endpoint = expandEnv(cfg.VectorStore.Qdrant.Endpoint)
	cfg.VectorStore.Qdrant.APIKey = expandEnv(cfg.VectorStore.Qdrant.APIKey)
	cfg.VectorStore.Qdrant.Collection = expandEnv(cfg.VectorStore.Qdrant.Collection)

	cfg.VectorStore.SQLite.Path = expandEnv(cfg.VectorStore.SQLite.Path)

	cfg.VectorStore.Redis.Addr = expandEnv(cfg.VectorStore.Redis.Addr)
	cfg.VectorStore.Redis.Password = expandEnv(cfg.VectorStore.Redis.Password)
	cfg.VectorStore.Redis.Tenant = expandEnv(cfg.VectorStore.Redis.Tenant)

	cfg.FUSE.Mountpoint = expandEnv(cfg.FUSE.Mountpoint)
	cfg.Indexer.CortexURL = expandEnv(cfg.Indexer.CortexURL)
	cfg.Indexer.CortexAPIKey = expandEnv(cfg.Indexer.CortexAPIKey)
	cfg.Indexer.CortexAPIKeyFile = expandEnv(cfg.Indexer.CortexAPIKeyFile)
	cfg.Indexer.SpaceID = expandEnv(cfg.Indexer.SpaceID)

	// Embedding
	cfg.Embedding.OpenAI.APIKey = expandEnv(cfg.Embedding.OpenAI.APIKey)
	cfg.Embedding.OpenAI.Model = expandEnv(cfg.Embedding.OpenAI.Model)
	cfg.Embedding.OpenAI.BaseURL = expandEnv(cfg.Embedding.OpenAI.BaseURL)

	cfg.Embedding.Cohere.APIKey = expandEnv(cfg.Embedding.Cohere.APIKey)
	cfg.Embedding.Cohere.Model = expandEnv(cfg.Embedding.Cohere.Model)

	cfg.Embedding.SiliconFlow.APIKey = expandEnv(cfg.Embedding.SiliconFlow.APIKey)
	cfg.Embedding.SiliconFlow.Model = expandEnv(cfg.Embedding.SiliconFlow.Model)

	cfg.Embedding.Ollama.BaseURL = expandEnv(cfg.Embedding.Ollama.BaseURL)
	cfg.Embedding.Ollama.Model = expandEnv(cfg.Embedding.Ollama.Model)
	cfg.Embedding.Ollama.APIKey = expandEnv(cfg.Embedding.Ollama.APIKey)

	// ExternalStore
	cfg.ExternalStore.S3.Bucket = expandEnv(cfg.ExternalStore.S3.Bucket)
	cfg.ExternalStore.S3.Region = expandEnv(cfg.ExternalStore.S3.Region)
	cfg.ExternalStore.Local.Path = expandEnv(cfg.ExternalStore.Local.Path)
}

// expandEnv replaces ${VAR} or $VAR with environment variable value
func expandEnv(s string) string {
	return os.Expand(s, func(key string) string {
		// Handle ${VAR} and $VAR
		return os.Getenv(strings.TrimSpace(key))
	})
}
