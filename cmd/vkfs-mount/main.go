//go:build fuse
// +build fuse

// vkfs-mount mounts a VKFS backed by Redis at the given mountpoint.
//
// Build:  go build -tags=fuse ./cmd/vkfs-mount
// Run:    vkfs-mount --config ~/.vkfs/config.yaml /mnt/vkfs
//
// Extra FUSE options can be passed after `--`, e.g.:
//   vkfs-mount /mnt/vkfs -- -o allow_other -o auto_unmount
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"

	fuselib "github.com/winfsp/cgofuse/fuse"

	"github.com/ZeroZ-lab/vkfs/internal/config"
	"github.com/ZeroZ-lab/vkfs/pkg/embedding"
	vkfuse "github.com/ZeroZ-lab/vkfs/pkg/fuse"
	"github.com/ZeroZ-lab/vkfs/pkg/vectorstore"
	"github.com/ZeroZ-lab/vkfs/pkg/vfs"
)

func main() {
	var (
		cfgPath = flag.String("config", "", "path to config.yaml (defaults to $VKFS_CONFIG or ~/.vkfs/config.yaml)")
	)
	flag.Parse()

	if flag.NArg() < 1 {
		fmt.Fprintln(os.Stderr, "usage: vkfs-mount [--config PATH] MOUNTPOINT [-- FUSE_OPTS]")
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

	vkfs := vkfuse.New(fs)
	defer vkfs.Shutdown()

	host := fuselib.NewFileSystemHost(vkfs)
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
