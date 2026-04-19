package vfs

import (
	"context"
	"fmt"
	"path/filepath"
	"time"
)

// Chmod updates POSIX mode bits. Fails if the path does not exist.
func (fs *VirtualFS) Chmod(ctx context.Context, path string, mode uint32) error {
	ms, err := fs.mutableStore()
	if err != nil {
		return err
	}

	fs.indexMu.Lock()
	defer fs.indexMu.Unlock()

	rec, err := ms.GetFile(ctx, path)
	if err != nil {
		return fmt.Errorf("Chmod: %w", err)
	}
	if rec == nil {
		return fmt.Errorf("Chmod: not found: %s", path)
	}
	rec.Mode = mode
	rec.Ctime = time.Now()
	if err := ms.UpsertFile(ctx, *rec); err != nil {
		return fmt.Errorf("Chmod: %w", err)
	}
	return ms.PublishChange(ctx, ChangeEvent{Op: "chmod", Slug: path, Mode: mode, Origin: fs.originID})
}

// Utimens updates access + modification timestamps.
func (fs *VirtualFS) Utimens(ctx context.Context, path string, atime, mtime time.Time) error {
	ms, err := fs.mutableStore()
	if err != nil {
		return err
	}

	fs.indexMu.Lock()
	defer fs.indexMu.Unlock()

	rec, err := ms.GetFile(ctx, path)
	if err != nil {
		return fmt.Errorf("Utimens: %w", err)
	}
	if rec == nil {
		return fmt.Errorf("Utimens: not found: %s", path)
	}
	if !atime.IsZero() {
		rec.Atime = atime
	}
	mtimeChanged := false
	if !mtime.IsZero() {
		rec.Mtime = mtime
		// Propagate to in-memory PathTree so ls/stat see the change without reloading.
		if n, ok := fs.tree.Nodes[path]; ok {
			n.ModTime = mtime
			fs.tree.Nodes[path] = n
			fs.buildIndexes()
			mtimeChanged = true
		}
	}
	if err := ms.UpsertFile(ctx, *rec); err != nil {
		return fmt.Errorf("Utimens: %w", err)
	}
	if mtimeChanged {
		if err := ms.UpsertNode(ctx, fs.tree.Nodes[path]); err != nil {
			return fmt.Errorf("Utimens: persist tree node: %w", err)
		}
	}
	return ms.PublishChange(ctx, ChangeEvent{Op: "utimens", Slug: path, Mtime: rec.Mtime, Origin: fs.originID})
}

// Symlink creates a symlink at link pointing to target. Target is stored verbatim
// (no dereference) — Readlink returns it as-is.
func (fs *VirtualFS) Symlink(ctx context.Context, target, link string) error {
	if link == "" || link == "/" {
		return fmt.Errorf("Symlink: link path required")
	}
	ms, err := fs.mutableStore()
	if err != nil {
		return err
	}

	fs.indexMu.Lock()
	defer fs.indexMu.Unlock()

	if _, exists := fs.nodeIndex[link]; exists {
		return fmt.Errorf("Symlink: %s already exists", link)
	}

	now := time.Now()
	rec := FileRecord{
		Slug:   link,
		Type:   NodeTypeSymlink,
		Mode:   0o777,
		Target: target,
		Size:   int64(len(target)),
		Mtime:  now, Atime: now, Ctime: now,
	}
	if err := ms.UpsertFile(ctx, rec); err != nil {
		return fmt.Errorf("Symlink: persist: %w", err)
	}

	newParents := fs.ensureParents(link)
	linkNode := VirtualNode{
		Path:    link,
		Name:    filepath.Base(link),
		IsDir:   false,
		Size:    int64(len(target)),
		ModTime: now,
		Metadata: map[string]string{
			"type":   string(NodeTypeSymlink),
			"target": target,
		},
	}
	fs.tree.Nodes[link] = linkNode
	upserts := append(newParents, linkNode)
	if err := ms.ApplyTreeDelta(ctx, upserts, nil); err != nil {
		return fmt.Errorf("Symlink: persist tree: %w", err)
	}
	fs.buildIndexes()

	return ms.PublishChange(ctx, ChangeEvent{Op: "symlink", Slug: link, Type: NodeTypeSymlink, Mtime: now, Origin: fs.originID})
}

// Readlink returns the target of a symlink.
func (fs *VirtualFS) Readlink(ctx context.Context, path string) (string, error) {
	ms, err := fs.mutableStore()
	if err != nil {
		return "", err
	}
	rec, err := ms.GetFile(ctx, path)
	if err != nil {
		return "", fmt.Errorf("Readlink: %w", err)
	}
	if rec == nil {
		return "", fmt.Errorf("Readlink: not found: %s", path)
	}
	if rec.Type != NodeTypeSymlink {
		return "", fmt.Errorf("Readlink: not a symlink: %s", path)
	}
	return rec.Target, nil
}

// SetXattr, GetXattr, ListXattrs, RemoveXattr are thin pass-throughs to the backend.
func (fs *VirtualFS) SetXattr(ctx context.Context, path, name string, value []byte) error {
	ms, err := fs.mutableStore()
	if err != nil {
		return err
	}
	return ms.SetXattr(ctx, path, name, value)
}

func (fs *VirtualFS) GetXattr(ctx context.Context, path, name string) ([]byte, error) {
	ms, err := fs.mutableStore()
	if err != nil {
		return nil, err
	}
	return ms.GetXattr(ctx, path, name)
}

func (fs *VirtualFS) ListXattrs(ctx context.Context, path string) ([]string, error) {
	ms, err := fs.mutableStore()
	if err != nil {
		return nil, err
	}
	return ms.ListXattrs(ctx, path)
}

func (fs *VirtualFS) RemoveXattr(ctx context.Context, path, name string) error {
	ms, err := fs.mutableStore()
	if err != nil {
		return err
	}
	return ms.RemoveXattr(ctx, path, name)
}

// CreateExclusive claims a path atomically. Used by FUSE for O_EXCL semantics
// (git's .git/index.lock, vim's .swp sentinel). Returns ErrExists when the slug is taken.
var ErrExists = fmt.Errorf("file already exists")

func (fs *VirtualFS) CreateExclusive(ctx context.Context, path string, mode uint32) error {
	if path == "" || path == "/" {
		return fmt.Errorf("CreateExclusive: path required")
	}
	ms, err := fs.mutableStore()
	if err != nil {
		return err
	}

	fs.indexMu.Lock()
	defer fs.indexMu.Unlock()

	now := time.Now()
	created, err := ms.CreateFileExclusive(ctx, FileRecord{
		Slug:  path,
		Type:  NodeTypeFile,
		Mode:  mode,
		Mtime: now, Atime: now, Ctime: now,
	})
	if err != nil {
		return fmt.Errorf("CreateExclusive: %w", err)
	}
	if !created {
		return ErrExists
	}

	newParents := fs.ensureParents(path)
	node := VirtualNode{
		Path: path, Name: filepath.Base(path), IsDir: false, ModTime: now,
	}
	fs.tree.Nodes[path] = node
	upserts := append(newParents, node)
	if err := ms.ApplyTreeDelta(ctx, upserts, nil); err != nil {
		return fmt.Errorf("CreateExclusive: persist tree: %w", err)
	}
	fs.buildIndexes()

	return ms.PublishChange(ctx, ChangeEvent{Op: "write", Slug: path, Type: NodeTypeFile, Mode: mode, Mtime: now, Origin: fs.originID})
}

// Lock acquires an advisory lock. The returned token must be passed back to Unlock.
func (fs *VirtualFS) Lock(ctx context.Context, key string, ttl time.Duration) (string, bool, error) {
	ms, err := fs.mutableStore()
	if err != nil {
		return "", false, err
	}
	return ms.AcquireLock(ctx, key, ttl)
}

// Unlock releases a previously acquired advisory lock.
func (fs *VirtualFS) Unlock(ctx context.Context, key, token string) error {
	ms, err := fs.mutableStore()
	if err != nil {
		return err
	}
	return ms.ReleaseLock(ctx, key, token)
}
