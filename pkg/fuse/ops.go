//go:build fuse
// +build fuse

package fuse

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	fuselib "github.com/winfsp/cgofuse/fuse"

	"gitlab.lvm.local/indentia/agentfs/pkg/vfs"
)

// normalize turns a FUSE path ("/a/b") into a VKFS path (same format).
// cgofuse always delivers forward-slash paths so we use them verbatim.
func normalize(p string) string {
	if p == "" {
		return "/"
	}
	return p
}

// fillStat populates a Stat_t from a VirtualNode + optional FileRecord.
func fillStat(st *fuselib.Stat_t, node vfs.VirtualNode, rec *vfs.FileRecord) {
	if node.IsDir {
		st.Mode = fuselib.S_IFDIR | 0o755
	} else if rec != nil && rec.Type == vfs.NodeTypeSymlink {
		st.Mode = fuselib.S_IFLNK | 0o777
	} else {
		st.Mode = fuselib.S_IFREG | 0o644
	}
	if rec != nil && rec.Mode != 0 {
		// Replace perms from rec.Mode while keeping type bits.
		st.Mode = (st.Mode &^ 0o7777) | (rec.Mode & 0o7777)
	}
	st.Size = node.Size
	if rec != nil && rec.Size > 0 {
		st.Size = rec.Size
	}
	st.Nlink = 1
	ts := fuselib.NewTimespec(node.ModTime)
	if rec != nil && !rec.Mtime.IsZero() {
		ts = fuselib.NewTimespec(rec.Mtime)
	}
	st.Mtim = ts
	st.Atim = ts
	st.Ctim = ts
	st.Birthtim = ts
}

// Getattr implements POSIX stat.
func (f *AgentFuse) Getattr(path string, stat *fuselib.Stat_t, fh uint64) int {
	path = normalize(path)
	node, err := f.vfs.Stat(path)
	if err != nil {
		return -fuselib.ENOENT
	}
	var rec *vfs.FileRecord
	if ms := asMutable(f.vfs); ms != nil {
		rec, _ = ms.GetFile(f.bgCtx, path)
	}
	fillStat(stat, node, rec)
	return 0
}

// Readdir lists directory entries. cgofuse expects us to call fill() for each name.
func (f *AgentFuse) Readdir(path string, fill func(name string, stat *fuselib.Stat_t, ofst int64) bool, ofst int64, fh uint64) int {
	path = normalize(path)
	nodes, err := f.vfs.Ls(path)
	if err != nil {
		return -fuselib.ENOENT
	}
	fill(".", nil, 0)
	fill("..", nil, 0)
	for _, n := range nodes {
		var st fuselib.Stat_t
		fillStat(&st, n, nil)
		if !fill(n.Name, &st, 0) {
			break
		}
	}
	return 0
}

// Open opens a file for reading. The content is pre-fetched into a per-FH buffer.
func (f *AgentFuse) Open(path string, flags int) (int, uint64) {
	path = normalize(path)

	node, err := f.vfs.Stat(path)
	if err != nil {
		return -fuselib.ENOENT, ^uint64(0)
	}
	if node.IsDir {
		return -fuselib.EISDIR, ^uint64(0)
	}

	of := &openFile{path: path, readOnly: (flags & (os.O_WRONLY | os.O_RDWR)) == 0}
	// Truncate on open-for-write.
	if flags&os.O_TRUNC != 0 {
		of.content = nil
		of.dirty = true
	} else {
		raw, err := f.vfs.ReadFileRaw(f.bgCtx, path)
		if err != nil {
			return -fuselib.EIO, ^uint64(0)
		}
		of.content = raw
	}
	if flags&os.O_APPEND != 0 {
		// Writes start at end-of-buffer; handled in Write.
	}

	fh := f.allocFH()
	f.putOpen(fh, of)
	return 0, fh
}

// Create atomically creates a new file. Honors O_EXCL.
func (f *AgentFuse) Create(path string, flags int, mode uint32) (int, uint64) {
	path = normalize(path)

	// O_EXCL semantics.
	if flags&os.O_EXCL != 0 {
		if err := f.vfs.CreateExclusive(f.bgCtx, path, mode); err != nil {
			if errors.Is(err, vfs.ErrExists) {
				return -fuselib.EEXIST, ^uint64(0)
			}
			return -fuselib.EIO, ^uint64(0)
		}
		of := &openFile{path: path, content: nil, dirty: false, mode: mode, excl: true}
		fh := f.allocFH()
		f.putOpen(fh, of)
		return 0, fh
	}

	// Regular create: always succeed, overwrite semantics.
	if err := f.vfs.Put(f.bgCtx, path, nil, mode, time.Now()); err != nil {
		return -fuselib.EIO, ^uint64(0)
	}
	of := &openFile{path: path, mode: mode, dirty: true}
	fh := f.allocFH()
	f.putOpen(fh, of)
	return 0, fh
}

// Read copies from the per-FH buffer into buff.
func (f *AgentFuse) Read(path string, buff []byte, ofst int64, fh uint64) int {
	of := f.getOpen(fh)
	if of == nil {
		return -fuselib.EBADF
	}
	if ofst >= int64(len(of.content)) {
		return 0
	}
	end := ofst + int64(len(buff))
	if end > int64(len(of.content)) {
		end = int64(len(of.content))
	}
	return copy(buff, of.content[ofst:end])
}

// Write buffers into the per-FH content; persisted on Release.
func (f *AgentFuse) Write(path string, buff []byte, ofst int64, fh uint64) int {
	of := f.getOpen(fh)
	if of == nil {
		return -fuselib.EBADF
	}
	end := ofst + int64(len(buff))
	if end > int64(len(of.content)) {
		newBuf := make([]byte, end)
		copy(newBuf, of.content)
		of.content = newBuf
	}
	copy(of.content[ofst:end], buff)
	of.dirty = true
	return len(buff)
}

// Truncate resizes a file to `size`. FUSE may call this on an open FH (fh != ^0) or via path.
func (f *AgentFuse) Truncate(path string, size int64, fh uint64) int {
	if of := f.getOpen(fh); of != nil {
		return resizeBuf(of, size)
	}
	// Path-level: load → resize → Put.
	raw, err := f.vfs.ReadFileRaw(f.bgCtx, normalize(path))
	if err != nil {
		return -fuselib.ENOENT
	}
	buf := resizeSlice(raw, size)
	if err := f.vfs.Put(f.bgCtx, normalize(path), buf, 0o644, time.Now()); err != nil {
		return -fuselib.EIO
	}
	return 0
}

// Release persists any dirty buffer back to VirtualFS.Put.
func (f *AgentFuse) Release(path string, fh uint64) int {
	of := f.dropOpen(fh)
	if of == nil {
		return 0
	}
	if !of.dirty {
		return 0
	}
	mode := of.mode
	if mode == 0 {
		mode = 0o644
	}
	if err := f.vfs.Put(f.bgCtx, of.path, of.content, mode, time.Now()); err != nil {
		return -fuselib.EIO
	}
	return 0
}

// Flush is a hint — we rely on Release for persistence, so no-op is correct.
func (f *AgentFuse) Flush(path string, fh uint64) int { return 0 }

// Fsync forces a write-back. Because every Release is already synchronous, this is a no-op.
func (f *AgentFuse) Fsync(path string, datasync bool, fh uint64) int { return 0 }

// Unlink removes a file. ENOENT when missing; EISDIR when it's a directory.
func (f *AgentFuse) Unlink(path string) int {
	path = normalize(path)
	node, err := f.vfs.Stat(path)
	if err != nil {
		return -fuselib.ENOENT
	}
	if node.IsDir {
		return -fuselib.EISDIR
	}
	if err := f.vfs.Delete(f.bgCtx, path); err != nil {
		return -fuselib.EIO
	}
	return 0
}

// Mkdir creates a directory.
func (f *AgentFuse) Mkdir(path string, mode uint32) int {
	if err := f.vfs.Mkdir(f.bgCtx, normalize(path), mode); err != nil {
		return -fuselib.EIO
	}
	return 0
}

// Rmdir removes an empty directory.
func (f *AgentFuse) Rmdir(path string) int {
	if err := f.vfs.Rmdir(f.bgCtx, normalize(path)); err != nil {
		if strings.Contains(err.Error(), "not empty") {
			return -fuselib.ENOTEMPTY
		}
		return -fuselib.ENOENT
	}
	return 0
}

// Rename moves a file or directory.
func (f *AgentFuse) Rename(oldpath, newpath string) int {
	if err := f.vfs.Rename(f.bgCtx, normalize(oldpath), normalize(newpath)); err != nil {
		return -fuselib.EIO
	}
	return 0
}

// Chmod updates mode bits.
func (f *AgentFuse) Chmod(path string, mode uint32) int {
	if err := f.vfs.Chmod(f.bgCtx, normalize(path), mode); err != nil {
		return -fuselib.ENOENT
	}
	return 0
}

// Chown is a no-op — VKFS is single-owner.
func (f *AgentFuse) Chown(path string, uid, gid uint32) int { return 0 }

// Utimens updates atime/mtime.
func (f *AgentFuse) Utimens(path string, tmsp []fuselib.Timespec) int {
	var atime, mtime time.Time
	if len(tmsp) >= 1 {
		atime = tmsp[0].Time()
	}
	if len(tmsp) >= 2 {
		mtime = tmsp[1].Time()
	}
	if err := f.vfs.Utimens(f.bgCtx, normalize(path), atime, mtime); err != nil {
		return -fuselib.ENOENT
	}
	return 0
}

// Statfs reports fake "unlimited" free space.
func (f *AgentFuse) Statfs(path string, stat *fuselib.Statfs_t) int {
	stat.Bsize = 4096
	stat.Frsize = 4096
	stat.Blocks = 1 << 30 // 4 TiB
	stat.Bfree = 1 << 30
	stat.Bavail = 1 << 30
	stat.Files = 1 << 20
	stat.Ffree = 1 << 20
	stat.Namemax = 255
	return 0
}

// Access always succeeds — POSIX permissions aren't enforced at this layer.
func (f *AgentFuse) Access(path string, mask uint32) int { return 0 }

// Symlink creates a symlink. cgofuse signature is (target, newpath).
func (f *AgentFuse) Symlink(target, newpath string) int {
	if err := f.vfs.Symlink(f.bgCtx, target, normalize(newpath)); err != nil {
		return -fuselib.EIO
	}
	return 0
}

// Readlink returns the target of a symlink.
func (f *AgentFuse) Readlink(path string) (int, string) {
	target, err := f.vfs.Readlink(f.bgCtx, normalize(path))
	if err != nil {
		return -fuselib.ENOENT, ""
	}
	return 0, target
}

// Setxattr, Getxattr, Listxattr, Removexattr — Band B.
func (f *AgentFuse) Setxattr(path, name string, value []byte, flags int) int {
	if err := f.vfs.SetXattr(f.bgCtx, normalize(path), name, value); err != nil {
		return -fuselib.EIO
	}
	return 0
}

func (f *AgentFuse) Getxattr(path, name string) (int, []byte) {
	v, err := f.vfs.GetXattr(f.bgCtx, normalize(path), name)
	if err != nil {
		return -fuselib.EIO, nil
	}
	if v == nil {
		return -fuselib.ENOATTR, nil
	}
	return 0, v
}

func (f *AgentFuse) Removexattr(path, name string) int {
	if err := f.vfs.RemoveXattr(f.bgCtx, normalize(path), name); err != nil {
		return -fuselib.EIO
	}
	return 0
}

func (f *AgentFuse) Listxattr(path string, fill func(name string) bool) int {
	names, err := f.vfs.ListXattrs(f.bgCtx, normalize(path))
	if err != nil {
		return -fuselib.EIO
	}
	for _, n := range names {
		if !fill(n) {
			break
		}
	}
	return 0
}

// ----- helpers ------------------------------------------------------------

// asMutable returns a MutableStore view of the VFS's backing store, or nil.
func asMutable(fs *vfs.VirtualFS) vfs.MutableStore {
	if ms, ok := fs.VectorStore().(vfs.MutableStore); ok {
		return ms
	}
	return nil
}

func resizeBuf(of *openFile, size int64) int {
	of.content = resizeSlice(of.content, size)
	of.dirty = true
	return 0
}

func resizeSlice(buf []byte, size int64) []byte {
	if size < 0 {
		return buf
	}
	if int64(len(buf)) == size {
		return buf
	}
	nb := make([]byte, size)
	copy(nb, buf)
	return nb
}

// dirPathContext is a tiny helper to avoid importing filepath from the Truncate path.
// Kept alongside the handlers to localise imports.
var _ = filepath.Dir

// Enforce a compile-time guard that AgentFuse satisfies cgofuse's interface.
var _ fuselib.FileSystemInterface = (*AgentFuse)(nil)

// Silence context import on platforms without it (always used above).
var _ = context.Background
