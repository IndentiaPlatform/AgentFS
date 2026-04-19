//go:build fuse
// +build fuse

// agentfs-mount mounts a VKFS backed by Redis at the given mountpoint.
//
// Build:  go build -tags=fuse ./cmd/agentfs-mount
// Run:    agentfs-mount --config ~/.agentfs/config.yaml /mnt/agentfs
//
// Extra FUSE options can be passed after `--`, e.g.:
//   agentfs-mount /mnt/agentfs -- -o allow_other -o auto_unmount
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"

	fuselib "github.com/winfsp/cgofuse/fuse"

	"gitlab.lvm.local/indentia/agentfs/internal/config"
	"gitlab.lvm.local/indentia/agentfs/pkg/embedding"
	vkfuse "gitlab.lvm.local/indentia/agentfs/pkg/fuse"
	"gitlab.lvm.local/indentia/agentfs/pkg/vectorstore"
	"gitlab.lvm.local/indentia/agentfs/pkg/vfs"
)

func main() {
	var (
		cfgPath = flag.String("config", "", "path to config.yaml (defaults to $AGENTFS_CONFIG or ~/.agentfs/config.yaml)")
	)
	flag.Parse()

	if flag.NArg() < 1 {
		fmt.Fprintln(os.Stderr, "usage: agentfs-mount [--config PATH] MOUNTPOINT [-- FUSE_OPTS]")
		os.Exit(2)
	}
	mountpoint := flag.Arg(0)
	fuseArgs := flag.Args()[1:]

	cfg, err := loadCfg(*cfgPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	embedder, err := embedding.NewFromConfig(cfg)
	if err != nil {
		log.Fatalf("embedding provider: %v", err)
	}

	store, err := vectorstore.NewFromConfig(cfg, embedder.Dimension())
	if err != nil {
		log.Fatalf("vector store: %v", err)
	}

	fs := vfs.NewVirtualFS(store, nil, embedder)
	if err := fs.Init(context.Background()); err != nil {
		log.Fatalf("VFS init: %v", err)
	}

	agentfs := vkfuse.New(fs)
	defer agentfs.Shutdown()

	host := fuselib.NewFileSystemHost(agentfs)
	host.SetCapReaddirPlus(true)
	log.Printf("mounting VKFS at %s", mountpoint)
	if !host.Mount(mountpoint, fuseArgs) {
		log.Fatalf("mount failed")
	}
}

func loadCfg(p string) (*config.Config, error) {
	if p != "" {
		return config.Load(p)
	}
	return config.LoadDefault()
}
