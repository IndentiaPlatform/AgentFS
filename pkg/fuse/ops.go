//go:build fuse
// +build fuse

package fuse

import (
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	fuselib "github.com/winfsp/cgofuse/fuse"

	"github.com/IndentiaPlatform/AgentFS/pkg/vfs"
)

// debugFUSE toggles verbose op logging via AGENTFS_DEBUG_FUSE=1.
var debugFUSE = os.Getenv("AGENTFS_DEBUG_FUSE") == "1"

func dlog(format string, args ...interface{}) {
	if debugFUSE {
		log.Printf("[fuse] "+format, args...)
	}
}

// normalize turns a FUSE path into the canonical AgentFS form:
//   - empty → "/"
//   - trailing slashes stripped (except the root itself)
//
// Trailing-slash normalisation matters for cache correctness: the kernel
// delivers "/a/b/" on mkdir() calls and "/a/b" on stat() lookups. If we key
// the cache by the raw path, an invalidate on mkdir (".../b/") won't clear a
// negative entry from an earlier stat (".../b") — and subsequent O_CREAT will
// hit ENOENT for a directory we just created.
func normalize(p string) string {
	if p == "" {
		return "/"
	}
	for len(p) > 1 && p[len(p)-1] == '/' {
		p = p[:len(p)-1]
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

// Getattr implements POSIX stat. Served from the in-process cache when warm;
// on miss, pulled from VirtualFS (PathTree in-memory) + Redis FileRecord.
func (f *AgentFuse) Getattr(path string, stat *fuselib.Stat_t, fh uint64) int {
	path = normalize(path)

	if isTrigrepPath(path) {
		return f.trigrepGetattr(path, stat)
	}

	if f.attrs != nil {
		if cached, ok, negative := f.attrs.get(path); ok {
			if negative {
				return -fuselib.ENOENT
			}
			*stat = cached
			return 0
		}
	}

	node, err := f.vfs.Stat(path)
	if err != nil {
		if f.attrs != nil {
			f.attrs.putNegative(path)
		}
		return -fuselib.ENOENT
	}
	var rec *vfs.FileRecord
	if !node.IsDir {
		if ms := asMutable(f.vfs); ms != nil {
			rec, _ = ms.GetFile(f.bgCtx, path)
		}
	}
	fillStat(stat, node, rec)
	if f.attrs != nil {
		f.attrs.put(path, *stat)
	}
	return 0
}

// Readdir lists directory entries. Cached per-path; a typical `find` or
// `git status` readdir-hammers the same directories repeatedly.
func (f *AgentFuse) Readdir(path string, fill func(name string, stat *fuselib.Stat_t, ofst int64) bool, ofst int64, fh uint64) int {
	path = normalize(path)

	if isTrigrepPath(path) {
		return f.trigrepReaddir(path, fill)
	}

	var nodes []vfs.VirtualNode
	if f.readdirs != nil {
		if cached, ok := f.readdirs.get(path); ok {
			nodes = cached
		}
	}
	if nodes == nil {
		got, err := f.vfs.Ls(path)
		if err != nil {
			return -fuselib.ENOENT
		}
		nodes = got
		if f.readdirs != nil {
			f.readdirs.put(path, nodes)
		}
	}

	fill(".", nil, 0)
	fill("..", nil, 0)
	for _, n := range nodes {
		var st fuselib.Stat_t
		fillStat(&st, n, nil)
		// Prime the attr-cache with the same stat we hand to the kernel.
		// `ls -l` and `find -ls` both follow Readdir with a per-entry
		// Getattr; without this prime each one round-trips through the
		// userspace handler. With it, those Getattrs become attrCache hits.
		if f.attrs != nil {
			childPath := joinPath(path, n.Name)
			f.attrs.put(childPath, st)
		}
		if !fill(n.Name, &st, 0) {
			break
		}
	}
	return 0
}

// joinPath builds an absolute child path under a parent. Faster than
// filepath.Join in this hot loop because we know both inputs are clean.
func joinPath(parent, name string) string {
	if parent == "/" {
		return "/" + name
	}
	return parent + "/" + name
}

// Open opens a file for reading. The content is pre-fetched into a per-FH buffer.
// If another FH currently holds a dirty write-buffer for this path, we snapshot
// its content so the new FH sees the in-flight writes (required by git's
// index-pack pattern: write pack → mmap-read pack via a second FD).
func (f *AgentFuse) Open(path string, flags int) (int, uint64) {
	path = normalize(path)

	if isTrigrepPath(path) {
		content, errc := f.trigrepOpen(path)
		if errc != 0 {
			return errc, ^uint64(0)
		}
		of := &openFile{path: path, content: content, readOnly: true}
		fh := f.allocFH()
		f.putOpen(fh, of)
		return 0, fh
	}

	node, err := f.vfs.Stat(path)
	if err != nil {
		return -fuselib.ENOENT, ^uint64(0)
	}
	if node.IsDir {
		return -fuselib.EISDIR, ^uint64(0)
	}

	writeIntent := (flags & (os.O_WRONLY | os.O_RDWR)) != 0
	of := &openFile{path: path, readOnly: !writeIntent}

	if flags&os.O_TRUNC != 0 {
		of.content = nil
		of.dirty = true
	} else if writer := f.getDirty(path); writer != nil {
		writer.mu.Lock()
		of.content = append([]byte(nil), writer.content...)
		writer.mu.Unlock()
	} else {
		// Try local cache before Redis. mtime check against PathTree node keeps
		// us from serving stale content after a remote-pod write (mtime changes
		// land in PathTree via UpsertPathTree).
		if f.local != nil {
			if data, hit := f.local.Get(path, node.ModTime); hit {
				of.content = data
			}
		}
		if of.content == nil {
			raw, err := f.vfs.ReadFileRaw(f.bgCtx, path)
			if err != nil {
				return -fuselib.EIO, ^uint64(0)
			}
			of.content = raw
			// Populate the local cache for subsequent opens.
			if f.local != nil {
				f.local.Put(path, raw, node.ModTime)
			}
		}
	}

	fh := f.allocFH()
	f.putOpen(fh, of)
	if writeIntent {
		f.markDirty(path, of)
	}
	dlog("Open %s fh=%d flags=0x%x writeIntent=%v prefilled=%d", path, fh, flags, writeIntent, len(of.content))
	return 0, fh
}

// Create atomically creates a new file. Honors O_EXCL.
func (f *AgentFuse) Create(path string, flags int, mode uint32) (int, uint64) {
	path = normalize(path)

	// O_EXCL semantics.
	if flags&os.O_EXCL != 0 {
		err := f.vfs.CreateExclusive(f.bgCtx, path, mode)
		dlog("Create[O_EXCL] %s flags=0x%x mode=%o err=%v", path, flags, mode, err)
		if err != nil {
			if errors.Is(err, vfs.ErrExists) {
				return -fuselib.EEXIST, ^uint64(0)
			}
			return -fuselib.EIO, ^uint64(0)
		}
		of := &openFile{path: path, content: nil, dirty: false, mode: mode, excl: true}
		fh := f.allocFH()
		f.putOpen(fh, of)
		f.markDirty(path, of)
		f.invalidateCaches(path)
		return 0, fh
	}

	// Regular create: always succeed, overwrite semantics.
	if err := f.vfs.Put(f.bgCtx, path, nil, mode, time.Now()); err != nil {
		return -fuselib.EIO, ^uint64(0)
	}
	f.invalidateCaches(path)
	of := &openFile{path: path, mode: mode, dirty: true}
	fh := f.allocFH()
	f.putOpen(fh, of)
	f.markDirty(path, of)
	return 0, fh
}

// Read copies from the per-FH buffer into buff.
// If another FH is actively writing to the same path, we forward reads to that
// FH's live buffer — so mmap/streaming readers see up-to-date bytes without
// waiting for Release. Critical for git index-pack.
func (f *AgentFuse) Read(path string, buff []byte, ofst int64, fh uint64) int {
	of := f.getOpen(fh)
	if of == nil {
		return -fuselib.EBADF
	}
	if writer := f.getDirty(normalize(path)); writer != nil && writer != of {
		writer.mu.Lock()
		defer writer.mu.Unlock()
		if ofst >= int64(len(writer.content)) {
			return 0
		}
		end := ofst + int64(len(buff))
		if end > int64(len(writer.content)) {
			end = int64(len(writer.content))
		}
		return copy(buff, writer.content[ofst:end])
	}

	of.mu.Lock()
	defer of.mu.Unlock()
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
// FUSE-T's NFS front-end issues concurrent writes to the same fh, so we must
// serialise mutations of of.content here. Without the lock, racing resizes lose
// bytes silently (observed: ~10 % loss on a 30 MB write during git-clone).
func (f *AgentFuse) Write(path string, buff []byte, ofst int64, fh uint64) int {
	of := f.getOpen(fh)
	if of == nil {
		return -fuselib.EBADF
	}
	of.mu.Lock()
	defer of.mu.Unlock()
	end := ofst + int64(len(buff))
	if end > int64(len(of.content)) {
		newBuf := make([]byte, end)
		copy(newBuf, of.content)
		of.content = newBuf
	}
	copy(of.content[ofst:end], buff)
	of.dirty = true
	dlog("Write %s fh=%d ofst=%d len=%d total=%d", path, fh, ofst, len(buff), len(of.content))
	return len(buff)
}

// Truncate resizes a file to `size`. FUSE may call this on an open FH (fh != ^0) or via path.
func (f *AgentFuse) Truncate(path string, size int64, fh uint64) int {
	if of := f.getOpen(fh); of != nil {
		of.mu.Lock()
		defer of.mu.Unlock()
		dlog("Truncate[fh] %s fh=%d size=%d prev=%d", path, fh, size, len(of.content))
		return resizeBufLocked(of, size)
	}
	// Path-level: load → resize → Put.
	p := normalize(path)
	raw, err := f.vfs.ReadFileRaw(f.bgCtx, p)
	if err != nil {
		return -fuselib.ENOENT
	}
	buf := resizeSlice(raw, size)
	dlog("Truncate[path] %s size=%d prev=%d", p, size, len(raw))
	if err := f.vfs.Put(f.bgCtx, p, buf, 0o644, time.Now()); err != nil {
		return -fuselib.EIO
	}
	f.invalidateCaches(p)
	return 0
}

// Release persists any dirty buffer back to VirtualFS.Put.
func (f *AgentFuse) Release(path string, fh uint64) int {
	of := f.dropOpen(fh)
	if of == nil {
		return 0
	}
	of.mu.Lock()
	defer of.mu.Unlock()
	defer f.clearDirty(of.path, of)
	if !of.dirty {
		return 0
	}
	mode := of.mode
	if mode == 0 {
		mode = 0o644
	}
	now := time.Now()
	dlog("Release %s fh=%d size=%d", of.path, fh, len(of.content))
	if err := f.vfs.Put(f.bgCtx, of.path, of.content, mode, now); err != nil {
		return -fuselib.EIO
	}
	f.invalidateCaches(of.path)
	// Mirror to local cache so the next Open serves from ext4 (and kernel page
	// cache) instead of Redis.
	if f.local != nil {
		f.local.Put(of.path, of.content, now)
	}
	return 0
}

// Flush is a hint — we rely on Release for persistence, so no-op is correct.
func (f *AgentFuse) Flush(path string, fh uint64) int { return 0 }

// Fsync forces a write-back of the per-FH buffer to Redis. Git and other tools
// call fsync before re-opening a file for read via a different FH (e.g. index-pack
// mmap-reads the .pack it just wrote). Without flushing here, the second FH sees
// stale content from Redis and fails integrity checks.
func (f *AgentFuse) Fsync(path string, datasync bool, fh uint64) int {
	of := f.getOpen(fh)
	if of == nil {
		return 0
	}
	of.mu.Lock()
	defer of.mu.Unlock()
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
	of.dirty = false
	f.invalidateCaches(of.path)
	return 0
}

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
	f.invalidateCaches(path)
	if f.local != nil {
		f.local.Invalidate(path)
	}
	return 0
}

// Mkdir creates a directory.
func (f *AgentFuse) Mkdir(path string, mode uint32) int {
	path = normalize(path)
	if err := f.vfs.Mkdir(f.bgCtx, path, mode); err != nil {
		return -fuselib.EIO
	}
	f.invalidateCaches(path)
	return 0
}

// Rmdir removes an empty directory.
func (f *AgentFuse) Rmdir(path string) int {
	path = normalize(path)
	if err := f.vfs.Rmdir(f.bgCtx, path); err != nil {
		if strings.Contains(err.Error(), "not empty") {
			return -fuselib.ENOTEMPTY
		}
		return -fuselib.ENOENT
	}
	f.invalidateCaches(path)
	return 0
}

// Rename moves a file or directory.
func (f *AgentFuse) Rename(oldpath, newpath string) int {
	old := normalize(oldpath)
	neu := normalize(newpath)
	if err := f.vfs.Rename(f.bgCtx, old, neu); err != nil {
		return -fuselib.EIO
	}
	// A directory rename moves a subtree — drop every cached descendant under old.
	f.invalidatePrefix(old)
	f.invalidatePrefix(neu)
	if f.local != nil {
		f.local.Invalidate(old)
	}
	return 0
}

// Chmod updates mode bits.
func (f *AgentFuse) Chmod(path string, mode uint32) int {
	path = normalize(path)
	if err := f.vfs.Chmod(f.bgCtx, path, mode); err != nil {
		return -fuselib.ENOENT
	}
	f.invalidateCaches(path)
	return 0
}

// Chown is a no-op — AgentFS is single-owner.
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
	path = normalize(path)
	if err := f.vfs.Utimens(f.bgCtx, path, atime, mtime); err != nil {
		return -fuselib.ENOENT
	}
	f.invalidateCaches(path)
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
	newpath = normalize(newpath)
	if err := f.vfs.Symlink(f.bgCtx, target, newpath); err != nil {
		return -fuselib.EIO
	}
	f.invalidateCaches(newpath)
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

// resizeBufLocked assumes of.mu is held.
func resizeBufLocked(of *openFile, size int64) int {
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
