package raft

import (
	"fmt"
	"slices"
)

// Persisted is everything a Storage hands back at start-up.
type Persisted struct {
	HardState HardState
	Snapshot  Snapshot // zero Index when there is none
	Entries   []Entry  // the log after Snapshot.Index, contiguous
}

// Storage is the durable side of a node. Every method must have reached stable storage when it returns:
// the node sends messages that depend on it right afterwards.
type Storage interface {
	// Load returns the persisted state; an empty Persisted for a fresh node.
	Load() (Persisted, error)
	// SaveHardState records the current term and vote.
	SaveHardState(HardState) error
	// Append writes entries. If entries[0].Index is not past the end of the log, the existing log from that
	// index on is dropped first (a follower overwriting a conflicting suffix).
	Append(entries []Entry) error
	// SaveSnapshot records a snapshot and drops log entries up to and including s.Index. With discardLog the
	// whole log is dropped (the snapshot replaced a log that disagreed with the leader's).
	SaveSnapshot(s Snapshot, discardLog bool) error
}

// MemStorage is a Storage that lives in memory. It is what the simulator uses; a "crash" there keeps the
// MemStorage and drops everything else, which matches a disk that survives a power cut.
type MemStorage struct {
	hs      HardState
	snap    Snapshot
	entries []Entry
}

// NewMemStorage returns an empty MemStorage.
func NewMemStorage() *MemStorage { return &MemStorage{} }

// Load implements Storage.
func (m *MemStorage) Load() (Persisted, error) {
	return Persisted{HardState: m.hs, Snapshot: m.snap, Entries: slices.Clone(m.entries)}, nil
}

// SaveHardState implements Storage.
func (m *MemStorage) SaveHardState(hs HardState) error {
	m.hs = hs
	return nil
}

// Append implements Storage.
func (m *MemStorage) Append(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	first := entries[0].Index
	if first <= m.snap.Index {
		return fmt.Errorf("append at %d is inside snapshot %d: %w", first, m.snap.Index, ErrCorrupt)
	}
	keep := int(first - m.snap.Index - 1)
	if keep > len(m.entries) {
		return fmt.Errorf("append at %d leaves a gap after %d: %w", first, m.snap.Index+uint64(len(m.entries)), ErrCorrupt)
	}
	m.entries = append(slices.Clone(m.entries[:keep]), entries...)
	return nil
}

// SaveSnapshot implements Storage.
func (m *MemStorage) SaveSnapshot(s Snapshot, discardLog bool) error {
	if discardLog || s.Index >= m.snap.Index+uint64(len(m.entries)) {
		m.entries = nil
	} else {
		m.entries = slices.Clone(m.entries[s.Index-m.snap.Index:])
	}
	m.snap = s
	return nil
}

// EntryAt returns the stored entry at index (used by the simulator's invariant checks).
func (m *MemStorage) EntryAt(index uint64) (Entry, bool) {
	if index <= m.snap.Index || index > m.snap.Index+uint64(len(m.entries)) {
		return Entry{}, false
	}
	return m.entries[index-m.snap.Index-1], true
}

// SnapshotIndex returns the index of the stored snapshot (0 when none).
func (m *MemStorage) SnapshotIndex() uint64 { return m.snap.Index }
