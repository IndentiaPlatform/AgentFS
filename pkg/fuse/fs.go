//go:build fuse
// +build fuse

// Package fuse exposes a VirtualFS as a POSIX filesystem via cgofuse.
//
// Supported ops are split into three bands (see plan):
//   Band A (MUST): Getattr, Readdir, Open/Read/Release, Create/Write/Flush/Release,
//                  Truncate, Unlink, Mkdir, Rmdir, Rename, Chmod, Utimens, Statfs, Fsync, Access.
//   Band B (STRONG): Symlink, Readlink, Xattr, O_EXCL via Create, Flock via Lock/Unlock.
//   Band C (SKIP):  Link (ENOSYS), Mknod (ENOSYS), Chown (no-op).
package fuse

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	fuselib "github.com/winfsp/cgofuse/fuse"

	"gitlab.lvm.local/indentia/agentfs/pkg/vfs"
)

// openFile tracks per-FH state: pending writes, dirty flag, pre-loaded read content.
type openFile struct {
	path     string
	content  []byte // current working buffer (reads + writes)
	dirty    bool
	readOnly bool
	mode     uint32
	excl     bool // true when created via O_EXCL
}

// AgentFuse is the cgofuse filesystem adapter.
type AgentFuse struct {
	fuselib.FileSystemBase

	vfs        *vfs.VirtualFS
	bgCtx      context.Context
	cancel     context.CancelFunc

	mu       sync.Mutex
	nextFH   uint64
	openMap  map[uint64]*openFile
}

// New creates a AgentFuse wrapping the given VirtualFS. The caller owns the VFS lifecycle.
func New(vfs *vfs.VirtualFS) *AgentFuse {
	ctx, cancel := context.WithCancel(context.Background())
	return &AgentFuse{
		vfs:     vfs,
		bgCtx:   ctx,
		cancel:  cancel,
		openMap: make(map[uint64]*openFile),
	}
}

// Shutdown cancels background contexts; call on unmount.
func (f *AgentFuse) Shutdown() {
	f.cancel()
}

// allocFH returns a fresh 64-bit file handle.
func (f *AgentFuse) allocFH() uint64 {
	return atomic.AddUint64(&f.nextFH, 1)
}

func (f *AgentFuse) putOpen(fh uint64, of *openFile) {
	f.mu.Lock()
	f.openMap[fh] = of
	f.mu.Unlock()
}

func (f *AgentFuse) getOpen(fh uint64) *openFile {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.openMap[fh]
}

func (f *AgentFuse) dropOpen(fh uint64) *openFile {
	f.mu.Lock()
	defer f.mu.Unlock()
	of := f.openMap[fh]
	delete(f.openMap, fh)
	return of
}

// nowTimespec returns a cgofuse Timespec for current UTC time.
func nowTimespec() fuselib.Timespec {
	return fuselib.NewTimespec(time.Now())
}
