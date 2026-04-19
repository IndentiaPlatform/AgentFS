package vfs

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"
)

// ErrMutableNotSupported is returned by VirtualFS write methods when the underlying
// VectorStore does not implement MutableStore (e.g. SQLite/Zilliz adapters).
var ErrMutableNotSupported = errors.New("mutable filesystem operations require a MutableStore backend (use vectorstore.backend=redis)")


// mutableStore returns the backend as a MutableStore or ErrMutableNotSupported.
func (fs *VirtualFS) mutableStore() (MutableStore, error) {
	m, ok := fs.vectorStore.(MutableStore)
	if !ok {
		return nil, ErrMutableNotSupported
	}
	return m, nil
}

// isBinary reports whether content looks binary (based on NUL byte presence in head).
// Used to skip chunking for blobs the embedding model cannot handle.
func isBinary(content []byte) bool {
	n := len(content)
	if n > 8192 {
		n = 8192
	}
	for i := 0; i < n; i++ {
		if content[i] == 0 {
			return true
		}
	}
	return false
}

// Put writes a file. The content is chunked + persisted; for binaries it is stored as an opaque blob.
// Embeddings are left empty — the async indexer back-fills them before pushing to Cortex.
func (fs *VirtualFS) Put(ctx context.Context, path string, content []byte, mode uint32, mtime time.Time) error {
	if path == "" || path == "/" {
		return fmt.Errorf("Put: path required")
	}
	ms, err := fs.mutableStore()
	if err != nil {
		return err
	}

	fs.indexMu.Lock()
	defer fs.indexMu.Unlock()

	if mtime.IsZero() {
		mtime = time.Now()
	}

	// Always store the raw content in the FileRecord blob — that's the canonical
	// byte-exact payload used for reads. Chunks are a secondary index view used
	// for text/vector search and may drop whitespace during tokenisation; they
	// must NEVER be the source of truth for `cat`.
	rec := FileRecord{
		Slug:    path,
		Type:    NodeTypeFile,
		Mode:    mode,
		Size:    int64(len(content)),
		Mtime:   mtime,
		Atime:   mtime,
		Ctime:   mtime,
		Content: append([]byte(nil), content...), // defensive copy
	}

	if err := ms.UpsertFile(ctx, rec); err != nil {
		return fmt.Errorf("Put: persist file: %w", err)
	}

	// Rebuild the chunk index (delete-then-insert keeps slugs consistent after truncation).
	if err := fs.vectorStore.DeleteChunksByPage(ctx, path); err != nil {
		return fmt.Errorf("Put: clear chunks: %w", err)
	}
	if !isBinary(content) && len(content) > 0 {
		chunks := SplitFile(path, content, 0)
		if len(chunks) > 0 {
			if err := fs.vectorStore.UpsertChunks(ctx, chunks); err != nil {
				return fmt.Errorf("Put: write chunks: %w", err)
			}
		}
	}

	// Update in-memory PathTree.
	newParents := fs.ensureParents(path)
	node := VirtualNode{
		Path:    path,
		Name:    filepath.Base(path),
		IsDir:   false,
		Size:    int64(len(content)),
		ModTime: mtime,
	}
	fs.tree.Nodes[path] = node
	upserts := append(newParents, node)
	if err := ms.ApplyTreeDelta(ctx, upserts, nil); err != nil {
		return fmt.Errorf("Put: persist tree: %w", err)
	}
	fs.buildIndexes()

	return ms.PublishChange(ctx, ChangeEvent{
		Op: "write", Slug: path, Type: NodeTypeFile,
		Size: rec.Size, Mode: mode, Mtime: mtime,
		Origin: fs.originID,
	})
}

// Delete removes a file or empty directory.
func (fs *VirtualFS) Delete(ctx context.Context, path string) error {
	if path == "" || path == "/" {
		return fmt.Errorf("Delete: cannot delete root")
	}
	ms, err := fs.mutableStore()
	if err != nil {
		return err
	}

	fs.indexMu.Lock()
	defer fs.indexMu.Unlock()

	node, exists := fs.nodeIndex[path]
	if !exists {
		return fmt.Errorf("Delete: not found: %s", path)
	}
	if node.IsDir && len(fs.pathIndex[path]) > 0 {
		return fmt.Errorf("Delete: directory not empty: %s", path)
	}

	op := "delete"
	if node.IsDir {
		op = "rmdir"
	}

	if err := ms.DeleteFile(ctx, path); err != nil {
		return fmt.Errorf("Delete: %w", err)
	}

	delete(fs.tree.Nodes, path)
	if err := ms.DeleteNode(ctx, path); err != nil {
		return fmt.Errorf("Delete: persist tree: %w", err)
	}
	fs.buildIndexes()

	return ms.PublishChange(ctx, ChangeEvent{Op: op, Slug: path, Origin: fs.originID})
}

// Rename moves a file or directory.
// For directories we only rewire the PathTree — there are no chunks/content to move for dirs.
// For files we delegate to the backend's RenameFile for chunk-slug continuity.
func (fs *VirtualFS) Rename(ctx context.Context, oldPath, newPath string) error {
	if oldPath == newPath {
		return nil
	}
	if oldPath == "/" || newPath == "/" {
		return fmt.Errorf("Rename: cannot rename root")
	}
	ms, err := fs.mutableStore()
	if err != nil {
		return err
	}

	fs.indexMu.Lock()
	defer fs.indexMu.Unlock()

	node, exists := fs.nodeIndex[oldPath]
	if !exists {
		return fmt.Errorf("Rename: source not found: %s", oldPath)
	}

	var (
		treeUpserts []VirtualNode
		treeDeletes []string
	)
	if node.IsDir {
		// Rewrite every descendant path in the tree.
		prefix := strings.TrimRight(oldPath, "/") + "/"
		newPrefix := strings.TrimRight(newPath, "/") + "/"
		updates := map[string]VirtualNode{}
		removals := []string{}
		for p, n := range fs.tree.Nodes {
			if p == oldPath {
				n.Path = newPath
				n.Name = filepath.Base(newPath)
				updates[newPath] = n
				removals = append(removals, p)
				continue
			}
			if strings.HasPrefix(p, prefix) {
				np := newPrefix + strings.TrimPrefix(p, prefix)
				n.Path = np
				updates[np] = n
				removals = append(removals, p)
				// Also move chunks/content on the backend for each nested file.
				if !n.IsDir {
					if err := ms.RenameFile(ctx, p, np); err != nil {
						return fmt.Errorf("Rename: nested %s→%s: %w", p, np, err)
					}
				}
			}
		}
		for _, p := range removals {
			delete(fs.tree.Nodes, p)
		}
		for p, n := range updates {
			fs.tree.Nodes[p] = n
			treeUpserts = append(treeUpserts, n)
		}
		treeDeletes = append(treeDeletes, removals...)
	} else {
		if err := ms.RenameFile(ctx, oldPath, newPath); err != nil {
			return fmt.Errorf("Rename: %w", err)
		}
		node.Path = newPath
		node.Name = filepath.Base(newPath)
		delete(fs.tree.Nodes, oldPath)
		fs.tree.Nodes[newPath] = node
		treeDeletes = append(treeDeletes, oldPath)
		treeUpserts = append(treeUpserts, node)
	}

	newParents := fs.ensureParents(newPath)
	treeUpserts = append(treeUpserts, newParents...)
	if err := ms.ApplyTreeDelta(ctx, treeUpserts, treeDeletes); err != nil {
		return fmt.Errorf("Rename: persist tree: %w", err)
	}
	fs.buildIndexes()

	return ms.PublishChange(ctx, ChangeEvent{Op: "rename", Slug: newPath, PrevSlug: oldPath, Origin: fs.originID})
}

// Mkdir creates a directory entry. Idempotent when the directory already exists.
func (fs *VirtualFS) Mkdir(ctx context.Context, path string, mode uint32) error {
	if path == "" || path == "/" {
		return nil
	}
	ms, err := fs.mutableStore()
	if err != nil {
		return err
	}

	fs.indexMu.Lock()
	defer fs.indexMu.Unlock()

	if n, ok := fs.nodeIndex[path]; ok {
		if n.IsDir {
			return nil
		}
		return fmt.Errorf("Mkdir: %s exists and is not a directory", path)
	}

	now := time.Now()
	rec := FileRecord{
		Slug:  path,
		Type:  NodeTypeDir,
		Mode:  mode,
		Mtime: now, Atime: now, Ctime: now,
	}
	if err := ms.UpsertFile(ctx, rec); err != nil {
		return fmt.Errorf("Mkdir: persist dir: %w", err)
	}

	newParents := fs.ensureParents(path)
	dirNode := VirtualNode{
		Path: path, Name: filepath.Base(path), IsDir: true, ModTime: now,
	}
	fs.tree.Nodes[path] = dirNode
	upserts := append(newParents, dirNode)
	if err := ms.ApplyTreeDelta(ctx, upserts, nil); err != nil {
		return fmt.Errorf("Mkdir: persist tree: %w", err)
	}
	fs.buildIndexes()

	return ms.PublishChange(ctx, ChangeEvent{Op: "mkdir", Slug: path, Type: NodeTypeDir, Mode: mode, Mtime: now, Origin: fs.originID})
}

// Rmdir is a thin alias for Delete on a directory, providing posix-symmetric naming.
func (fs *VirtualFS) Rmdir(ctx context.Context, path string) error {
	node, exists := fs.nodeIndex[path]
	if !exists {
		return fmt.Errorf("Rmdir: not found: %s", path)
	}
	if !node.IsDir {
		return fmt.Errorf("Rmdir: not a directory: %s", path)
	}
	return fs.Delete(ctx, path)
}

// ensureParents creates directory nodes for all ancestors of path. Returns
// the slice of nodes that were newly created so callers can include them in
// the per-mutation tree delta sent to Redis.
func (fs *VirtualFS) ensureParents(path string) []VirtualNode {
	if fs.tree.Nodes == nil {
		fs.tree.Nodes = make(map[string]VirtualNode)
	}
	return ensureDirInTree(&fs.tree, filepath.Dir(path))
}

// ReadFileRaw returns a file's byte-exact stored content.
// Prefers the FileRecord.Content blob (byte-accurate, always set by Put).
// Falls back to chunk reassembly for files ingested via the legacy Ingest path,
// which does not populate FileRecord yet. Returns ([], nil) for empty files.
func (fs *VirtualFS) ReadFileRaw(ctx context.Context, path string) ([]byte, error) {
	if ms, ok := fs.vectorStore.(MutableStore); ok {
		rec, err := ms.GetFile(ctx, path)
		if err != nil {
			return nil, err
		}
		if rec != nil {
			// A Put() always sets Content — even for empty files it's a non-nil zero-length slice.
			// A nil Content + Size>0 means the record was written by something other than Put
			// (e.g. legacy Ingest); fall through to chunk reassembly in that case.
			if rec.Content != nil {
				return rec.Content, nil
			}
		}
	}
	text, err := fs.Cat(ctx, path)
	if err != nil {
		return nil, err
	}
	return []byte(text), nil
}
