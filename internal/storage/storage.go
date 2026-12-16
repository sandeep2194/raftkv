// Package storage is the on-disk implementation of raft.Storage: an append-only write-ahead log plus
// snapshot files, with log compaction by atomic file replacement.
//
// Layout of a data directory:
//
//	wal.log          CRC-framed JSON records: hard state, entry batches, and a snapshot marker
//	snap-<index>.json  one snapshot per compaction; the marker in wal.log says which one is current
//
// A record is [4-byte length][4-byte CRC32-C of payload][payload]. A torn final record (a crash in the middle
// of a write) is detected by its length or CRC and cut off on open. Compaction writes the new snapshot file,
// then writes a complete replacement WAL (hard state, snapshot marker, remaining entries) and renames it over
// the old one; the rename is the commit point, so a crash at any moment leaves either the old or the new
// state, never a mix.
package storage

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/sandeep2194/raftkv/internal/raft"
)

const walName = "wal.log"

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type recordKind string

const (
	recHardState recordKind = "hardstate"
	recEntries   recordKind = "entries"
	recSnapshot  recordKind = "snapshot"
)

type record struct {
	Kind      recordKind     `json:"kind"`
	HardState raft.HardState `json:"hard_state"`
	Entries   []raft.Entry   `json:"entries,omitempty"`
	SnapIndex uint64         `json:"snap_index,omitempty"`
	SnapTerm  uint64         `json:"snap_term,omitempty"`
}

// Options tunes a File storage.
type Options struct {
	NoSync bool // skip fsync; for tests only: a power cut may lose acknowledged writes
}

// File is a raft.Storage backed by a directory.
type File struct {
	dir  string
	opts Options
	wal  *os.File

	// A mirror of what is on disk, needed to rewrite the WAL when compacting.
	hs      raft.HardState
	snap    raft.Snapshot
	entries []raft.Entry
}

// Open opens (creating if needed) the storage in dir and replays its log.
func Open(dir string, opts Options) (*File, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("storage: create %s: %w", dir, err)
	}
	f := &File{dir: dir, opts: opts}
	if err := f.replay(); err != nil {
		return nil, err
	}
	w, err := os.OpenFile(filepath.Join(dir, walName), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("storage: open wal: %w", err)
	}
	f.wal = w
	return f, nil
}

// Close closes the log file.
func (f *File) Close() error { return f.wal.Close() }

// Load implements raft.Storage.
func (f *File) Load() (raft.Persisted, error) {
	return raft.Persisted{HardState: f.hs, Snapshot: f.snap, Entries: slices.Clone(f.entries)}, nil
}

// SaveHardState implements raft.Storage.
func (f *File) SaveHardState(hs raft.HardState) error {
	if err := f.write(record{Kind: recHardState, HardState: hs}); err != nil {
		return err
	}
	f.hs = hs
	return nil
}

// Append implements raft.Storage.
func (f *File) Append(entries []raft.Entry) error {
	if len(entries) == 0 {
		return nil
	}
	if err := f.applyEntries(entries); err != nil {
		return err
	}
	return f.write(record{Kind: recEntries, Entries: entries})
}

// applyEntries updates the in-memory mirror (and validates contiguity) before the record is written.
func (f *File) applyEntries(entries []raft.Entry) error {
	first := entries[0].Index
	keep := int64(first) - int64(f.snap.Index) - 1
	if keep < 0 || keep > int64(len(f.entries)) {
		return fmt.Errorf("storage: append at %d does not follow log (%d, %d]: %w", first, f.snap.Index, f.snap.Index+uint64(len(f.entries)), raft.ErrCorrupt)
	}
	f.entries = append(slices.Clone(f.entries[:keep]), entries...)
	return nil
}

// SaveSnapshot implements raft.Storage.
func (f *File) SaveSnapshot(s raft.Snapshot, discardLog bool) error {
	var rest []raft.Entry
	if !discardLog && s.Index < f.snap.Index+uint64(len(f.entries)) {
		rest = slices.Clone(f.entries[s.Index-f.snap.Index:])
	}
	if s.Index < f.snap.Index {
		return fmt.Errorf("storage: snapshot %d older than current %d: %w", s.Index, f.snap.Index, raft.ErrCorrupt)
	}
	body, err := encode(s)
	if err != nil {
		return err
	}
	if err := writeFileAtomic(f.dir, snapName(s.Index), body, !f.opts.NoSync); err != nil {
		return err
	}
	if err := f.rewriteWAL(f.hs, s, rest); err != nil {
		return err
	}
	old := f.snap.Index
	f.snap, f.entries = s, rest
	if old != s.Index {
		if err := os.Remove(filepath.Join(f.dir, snapName(old))); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("storage: remove old snapshot: %w", err)
		}
	}
	return nil
}

func snapName(index uint64) string { return fmt.Sprintf("snap-%020d.json", index) }

func encode(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("storage: encode %T: %w", v, err)
	}
	return b, nil
}

func encodeFrame(r record) ([]byte, error) {
	b, err := encode(r)
	if err != nil {
		return nil, err
	}
	return frame(b), nil
}

func frame(payload []byte) []byte {
	buf := make([]byte, 8, 8+len(payload))
	binary.BigEndian.PutUint32(buf[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(buf[4:8], crc32.Checksum(payload, crcTable))
	return append(buf, payload...)
}

func (f *File) write(r record) error {
	b, err := encodeFrame(r)
	if err != nil {
		return err
	}
	if _, err := f.wal.Write(b); err != nil {
		return fmt.Errorf("storage: write wal: %w", err)
	}
	return f.sync(f.wal)
}

func (f *File) sync(file *os.File) error {
	if f.opts.NoSync {
		return nil
	}
	if err := file.Sync(); err != nil {
		return fmt.Errorf("storage: fsync: %w", err)
	}
	return nil
}

// rewriteWAL atomically replaces the WAL with: hard state, snapshot marker, entries.
func (f *File) rewriteWAL(hs raft.HardState, s raft.Snapshot, entries []raft.Entry) error {
	recs := []record{{Kind: recHardState, HardState: hs}, {Kind: recSnapshot, SnapIndex: s.Index, SnapTerm: s.Term}}
	if len(entries) > 0 {
		recs = append(recs, record{Kind: recEntries, Entries: entries})
	}
	var buf []byte
	for _, r := range recs {
		b, err := encodeFrame(r)
		if err != nil {
			return err
		}
		buf = append(buf, b...)
	}
	if err := writeFileAtomic(f.dir, walName, buf, !f.opts.NoSync); err != nil {
		return err
	}
	// The old handle points at the replaced inode; reopen on the new file.
	if err := f.wal.Close(); err != nil {
		return fmt.Errorf("storage: close old wal: %w", err)
	}
	w, err := os.OpenFile(filepath.Join(f.dir, walName), os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("storage: reopen wal: %w", err)
	}
	f.wal = w
	return nil
}

// writeFileAtomic writes dir/name via a temporary file and a rename, syncing the file and the directory.
func writeFileAtomic(dir, name string, data []byte, doSync bool) error {
	tmp := filepath.Join(dir, name+".tmp")
	file, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("storage: create %s: %w", tmp, err)
	}
	if _, werr := file.Write(data); werr != nil {
		_ = file.Close() // the write error is the one worth reporting
		return fmt.Errorf("storage: write %s: %w", tmp, werr)
	}
	if doSync {
		if serr := file.Sync(); serr != nil {
			_ = file.Close() // as above
			return fmt.Errorf("storage: fsync %s: %w", tmp, serr)
		}
	}
	if cerr := file.Close(); cerr != nil {
		return fmt.Errorf("storage: close %s: %w", tmp, cerr)
	}
	if rerr := os.Rename(tmp, filepath.Join(dir, name)); rerr != nil {
		return fmt.Errorf("storage: rename %s: %w", tmp, rerr)
	}
	if !doSync {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("storage: open dir: %w", err)
	}
	defer d.Close() //nolint:errcheck // read-only handle
	if err := d.Sync(); err != nil {
		return fmt.Errorf("storage: fsync dir: %w", err)
	}
	return nil
}

// replay rebuilds the mirror from wal.log, cutting a torn tail, and loads the snapshot the log points at.
func (f *File) replay() error {
	path := filepath.Join(f.dir, walName)
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("storage: open wal: %w", err)
	}
	defer file.Close() //nolint:errcheck // read-only handle

	r := bufio.NewReader(file)
	var good int64
	for {
		rec, n, err := readRecord(r)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, errTorn) {
				break
			}
			return err
		}
		if err := f.applyRecord(rec); err != nil {
			return err
		}
		good += n
	}
	if info, err := file.Stat(); err != nil {
		return fmt.Errorf("storage: stat wal: %w", err)
	} else if info.Size() > good {
		if err := os.Truncate(path, good); err != nil {
			return fmt.Errorf("storage: cut torn wal tail: %w", err)
		}
	}
	if f.snap.Index > 0 {
		b, err := os.ReadFile(filepath.Join(f.dir, snapName(f.snap.Index)))
		if err != nil {
			return fmt.Errorf("storage: read snapshot %d named by the wal: %w", f.snap.Index, err)
		}
		var s raft.Snapshot
		if err := json.Unmarshal(b, &s); err != nil {
			return fmt.Errorf("storage: decode snapshot %d: %w", f.snap.Index, err)
		}
		f.snap = s
	}
	return nil
}

var errTorn = errors.New("torn record")

func readRecord(r *bufio.Reader) (record, int64, error) {
	var hdr [8]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return record{}, 0, io.EOF
		}
		return record{}, 0, errTorn // partial header
	}
	size, sum := binary.BigEndian.Uint32(hdr[0:4]), binary.BigEndian.Uint32(hdr[4:8])
	if size > 1<<30 {
		return record{}, 0, errTorn
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(r, payload); err != nil {
		return record{}, 0, errTorn
	}
	if crc32.Checksum(payload, crcTable) != sum {
		return record{}, 0, errTorn
	}
	var rec record
	if err := json.Unmarshal(payload, &rec); err != nil {
		return record{}, 0, errTorn
	}
	return rec, int64(8 + size), nil
}

func (f *File) applyRecord(rec record) error {
	switch rec.Kind {
	case recHardState:
		f.hs = rec.HardState
	case recSnapshot:
		f.snap = raft.Snapshot{Index: rec.SnapIndex, Term: rec.SnapTerm}
		f.entries = nil
	case recEntries:
		if len(rec.Entries) == 0 {
			return nil
		}
		return f.applyEntries(rec.Entries)
	default:
		return fmt.Errorf("storage: unknown record kind %q: %w", rec.Kind, raft.ErrCorrupt)
	}
	return nil
}
