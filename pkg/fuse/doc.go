// Package fuse exposes a VirtualFS as a POSIX filesystem via cgofuse.
//
// BUILD TAGS: This package requires a FUSE userspace library to be installed:
//   - macOS: macFUSE (`brew install --cask macfuse`) OR FUSE-T (`brew tap macos-fuse-t/cask && brew install --cask fuse-t`).
//   - Linux: `libfuse-dev` / `fuse3-devel`.
//   - Windows: WinFsp.
//
// Because the FUSE headers are not available in every environment, all FUSE-
// dependent code is guarded by the `fuse` build tag. Build the mount binary with:
//
//	go build -tags=fuse ./cmd/agentfs-mount
//
// The library (pkg/vfs, pkg/vectorstore, pkg/indexer) builds without the tag and
// is fully testable in environments without FUSE.
package fuse
