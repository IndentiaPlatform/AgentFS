package vfs

import (
	"context"
	"time"
)

// NodeType identifies the kind of filesystem entry a FileRecord represents.
type NodeType string

const (
	NodeTypeFile    NodeType = "file"
	NodeTypeDir     NodeType = "dir"
	NodeTypeSymlink NodeType = "symlink"
)

// FileRecord is the stored form of a file, directory, or symlink.
// It lives alongside chunks (for text content) but also supports opaque content blobs
// for binaries that cannot be meaningfully chunked/embedded.
type FileRecord struct {
	Slug    string            `json:"slug"`
	Type    NodeType          `json:"type"`
	Mode    uint32            `json:"mode"`     // POSIX mode bits
	Size    int64             `json:"size"`
	Mtime   time.Time         `json:"mtime"`
	Atime   time.Time         `json:"atime"`
	Ctime   time.Time         `json:"ctime"`
	Target  string            `json:"target,omitempty"`  // symlink target
	Content []byte            `json:"content,omitempty"` // byte-exact raw blob; source of truth for reads
	Xattrs  map[string][]byte `json:"-"`                 // serialised separately per field
}

// ChangeEvent is what the FUSE/write-path emits on the change stream.
// Consumers (Cortex indexer, future replicators) debounce and coalesce by slug.
type ChangeEvent struct {
	Op       string    `json:"op"`                  // "write" | "delete" | "rename" | "chmod" | "utimens" | "mkdir" | "rmdir" | "symlink"
	Slug     string    `json:"slug"`
	PrevSlug string    `json:"prev_slug,omitempty"` // for rename
	Type     NodeType  `json:"type,omitempty"`
	Size     int64     `json:"size,omitempty"`
	Mode     uint32    `json:"mode,omitempty"`
	Mtime    time.Time `json:"mtime,omitempty"`
	At       time.Time `json:"at"` // event wall-clock time

	// Origin identifies the pod that emitted the event. Cross-pod consumers
	// (the FUSE PathTree refresher in particular) skip events whose Origin
	// matches their own — those are self-writes already reflected in the
	// in-memory index. Zero value means unknown / pre-multipod-aware writer.
	Origin string `json:"origin,omitempty"`
}

// MutableStore is the superset of VectorStore needed by the FUSE write-path.
// Only the Redis adapter implements this today; SQLite and Zilliz adapters
// return ErrMutableNotSupported from the backend-validation path.
type MutableStore interface {
	// File metadata + optional content blob (for non-chunked files).
	UpsertFile(ctx context.Context, rec FileRecord) error
	GetFile(ctx context.Context, slug string) (*FileRecord, error)
	DeleteFile(ctx context.Context, slug string) error

	// RenameFile moves a file's metadata, content and chunks from oldSlug to newSlug atomically.
	RenameFile(ctx context.Context, oldSlug, newSlug string) error

	// CreateFileExclusive is the O_EXCL primitive used by git's .index.lock and friends.
	// Returns (true, nil) on success and (false, nil) when the slug already exists.
	CreateFileExclusive(ctx context.Context, rec FileRecord) (created bool, err error)

	// Advisory locks (flock). Token is required for Release.
	AcquireLock(ctx context.Context, key string, ttl time.Duration) (token string, acquired bool, err error)
	ReleaseLock(ctx context.Context, key, token string) error

	// Extended attributes (xattrs) — implemented per-slug as hash fields.
	SetXattr(ctx context.Context, slug, name string, value []byte) error
	GetXattr(ctx context.Context, slug, name string) ([]byte, error)
	ListXattrs(ctx context.Context, slug string) ([]string, error)
	RemoveXattr(ctx context.Context, slug, name string) error

	// PublishChange emits an event to the change stream. Used by the write path to
	// trigger async Cortex indexing.
	PublishChange(ctx context.Context, event ChangeEvent) error

	// PathTree per-node mutations. These are atomic at the Redis level (HSET /
	// HDEL on the agentfs:tree hash) and replace the legacy "GET tree → modify
	// → SET tree" pattern that silently dropped concurrent writes between
	// pods. ApplyTreeDelta runs both in one transaction pipeline.
	UpsertNode(ctx context.Context, node VirtualNode) error
	DeleteNode(ctx context.Context, path string) error
	ApplyTreeDelta(ctx context.Context, upserts []VirtualNode, deletes []string) error
}
