package trigrep

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Reader is a pure-Go client for the on-disk index that trigrep writes to
// `<root>/.trigrep/`. Embedding it in a process skips the CLI subprocess and
// makes per-query overhead ~100 µs instead of ~40 ms (cold spawn + argv parse).
//
// Format reference (matches the Rust writer in trigrep-index/src/ondisk.rs):
//
//   lookup.bin   — sorted array of 16-byte records
//                    u32 trigram_hash  (little-endian)
//                    u64 postings_offset
//                    u32 postings_length  (in 6-byte entries)
//   postings.bin — concatenated 6-byte entries:
//                    u32 file_id
//                    u8  loc_mask (unused here)
//                    u8  next_mask (unused here)
//   files.bin    — concatenated variable-length records:
//                    u32 file_id
//                    u32 path_len
//                    path_len bytes (UTF-8)
//   meta.json    — small JSON with version + counts + timestamps.
//
// All little-endian. All files mmap-safe; we read them once into memory at
// Open time — reindexing writes new files atomically so a stale Reader stays
// consistent until the caller replaces it.
type Reader struct {
	lookup   []lookupEntry
	postings []byte
	files    map[uint32]string
	filePath string // so the handler can rewrite relative → absolute
}

type lookupEntry struct {
	hash    uint32
	offset  uint64
	entries uint32
}

// OpenReader loads the index written under <root>/.trigrep/.
func OpenReader(root string) (*Reader, error) {
	dir := filepath.Join(root, ".trigrep")
	lk, err := os.ReadFile(filepath.Join(dir, "lookup.bin"))
	if err != nil {
		return nil, fmt.Errorf("trigrep reader: lookup.bin: %w", err)
	}
	if len(lk)%16 != 0 {
		return nil, fmt.Errorf("trigrep reader: lookup.bin size %d not 16-aligned", len(lk))
	}
	entries := make([]lookupEntry, 0, len(lk)/16)
	for i := 0; i < len(lk); i += 16 {
		entries = append(entries, lookupEntry{
			hash:    binary.LittleEndian.Uint32(lk[i:]),
			offset:  binary.LittleEndian.Uint64(lk[i+4:]),
			entries: binary.LittleEndian.Uint32(lk[i+12:]),
		})
	}

	post, err := os.ReadFile(filepath.Join(dir, "postings.bin"))
	if err != nil {
		return nil, fmt.Errorf("trigrep reader: postings.bin: %w", err)
	}

	fb, err := os.ReadFile(filepath.Join(dir, "files.bin"))
	if err != nil {
		return nil, fmt.Errorf("trigrep reader: files.bin: %w", err)
	}
	files, err := decodeFilesBin(fb)
	if err != nil {
		return nil, err
	}

	return &Reader{lookup: entries, postings: post, files: files}, nil
}

func decodeFilesBin(b []byte) (map[uint32]string, error) {
	// files.bin layout per entry: u32 file_id, u16 path_len, path_bytes (UTF-8).
	out := make(map[uint32]string, 1024)
	for len(b) > 0 {
		if len(b) < 6 {
			return nil, io.ErrUnexpectedEOF
		}
		id := binary.LittleEndian.Uint32(b[0:])
		plen := int(binary.LittleEndian.Uint16(b[4:]))
		if 6+plen > len(b) {
			return nil, io.ErrUnexpectedEOF
		}
		out[id] = string(b[6 : 6+plen])
		b = b[6+plen:]
	}
	return out, nil
}

// trigramHash matches trigrep-index/src/types.rs::trigram_hash exactly:
//   ((a as u32) << 16) | ((b as u32) << 8) | (c as u32)
// The first byte lives in the HIGH 16 bits, not the low 16. An earlier draft
// had these swapped, which turned every lookup into a collision roulette.
func trigramHash(a, b, c byte) uint32 {
	return uint32(a)<<16 | uint32(b)<<8 | uint32(c)
}

// postingList returns the de-duplicated, sorted set of file_ids that contain
// the given trigram. A trigram may appear multiple times in a file, so the
// raw postings list contains repeat entries; we collapse them here.
func (r *Reader) postingList(hash uint32) []uint32 {
	i := sort.Search(len(r.lookup), func(i int) bool { return r.lookup[i].hash >= hash })
	if i == len(r.lookup) || r.lookup[i].hash != hash {
		return nil
	}
	e := r.lookup[i]
	start := e.offset
	n := int(e.entries)
	if int(start)+n*6 > len(r.postings) {
		return nil
	}
	raw := make([]uint32, n)
	for k := 0; k < n; k++ {
		off := int(start) + k*6
		raw[k] = binary.LittleEndian.Uint32(r.postings[off:])
	}
	sort.Slice(raw, func(i, j int) bool { return raw[i] < raw[j] })
	out := raw[:0]
	var last uint32
	for k, v := range raw {
		if k == 0 || v != last {
			out = append(out, v)
			last = v
		}
	}
	return out
}

// FilesWithLiteral returns the set of file paths (relative to the index root)
// whose content *may* contain the literal string `lit`. Sound over-approximation
// for len(lit) ≥ 3; shorter literals bypass the index and return nil.
func (r *Reader) FilesWithLiteral(lit string) []string {
	if len(lit) < 3 {
		return nil
	}
	// Gather posting lists first so we can intersect smallest-first (fewer ops).
	lists := make([][]uint32, 0, len(lit)-2)
	for i := 0; i+3 <= len(lit); i++ {
		h := trigramHash(lit[i], lit[i+1], lit[i+2])
		pl := r.postingList(h)
		if len(pl) == 0 {
			return nil
		}
		lists = append(lists, pl)
	}
	// Intersect smallest → largest.
	sort.Slice(lists, func(i, j int) bool { return len(lists[i]) < len(lists[j]) })
	acc := append([]uint32(nil), lists[0]...)
	for _, pl := range lists[1:] {
		acc = intersectSorted(acc, pl)
		if len(acc) == 0 {
			return nil
		}
	}
	out := make([]string, 0, len(acc))
	for _, id := range acc {
		if p, ok := r.files[id]; ok {
			out = append(out, p)
		}
	}
	sort.Strings(out)
	return out
}

// intersectSorted merges two already-sorted u32 slices into a fresh result.
func intersectSorted(a, b []uint32) []uint32 {
	out := make([]uint32, 0, min(len(a), len(b)))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] == b[j]:
			out = append(out, a[i])
			i++
			j++
		case a[i] < b[j]:
			i++
		default:
			j++
		}
	}
	return out
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// intersect returns the sorted intersection of two u32 slices.
// Inputs are not required to be sorted; we sort in place for correctness.
func intersect(a, b []uint32) []uint32 {
	sort.Slice(a, func(i, j int) bool { return a[i] < a[j] })
	sort.Slice(b, func(i, j int) bool { return b[i] < b[j] })
	out := make([]uint32, 0, len(a))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] == b[j]:
			out = append(out, a[i])
			i++
			j++
		case a[i] < b[j]:
			i++
		default:
			j++
		}
	}
	return out
}

// FilesContaining checks the candidate set from FilesWithLiteral against the
// real on-disk content (fast ext4 scan) for exact substring matches. Kept as
// a helper so callers that need strict semantics can verify without spawning
// grep; callers that can tolerate the tiny false-positive rate skip this.
func (r *Reader) FilesContaining(root, lit string) ([]string, error) {
	if len(lit) < 3 {
		return nil, fmt.Errorf("literal too short for indexed search (%d < 3)", len(lit))
	}
	cands := r.FilesWithLiteral(lit)
	if len(cands) == 0 {
		return nil, nil
	}
	needle := []byte(lit)
	var hits []string
	for _, rel := range cands {
		abs := filepath.Join(root, rel)
		b, err := os.ReadFile(abs)
		if err != nil {
			continue
		}
		if bytes.Contains(b, needle) {
			hits = append(hits, rel)
		}
	}
	sort.Strings(hits)
	return hits, nil
}

// Normalise path separators for cross-platform correctness when callers
// pass a Windows-style path on a Linux host (rare, but defensive).
func normSlashes(s string) string {
	return strings.ReplaceAll(s, "\\", "/")
}

// TrigramHashFor is a debug-only export of the internal hasher.
func TrigramHashFor(a, b, c byte) uint32 { return trigramHash(a, b, c) }

// PostingListForTest exposes postingList for debug builds.
func (r *Reader) PostingListForTest(h uint32) []uint32 { return r.postingList(h) }

// FilesForTest exposes the file-id → path map.
func (r *Reader) FilesForTest() map[uint32]string { return r.files }
