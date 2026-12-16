package storage

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/sandeep2194/raftkv/internal/raft"
)

func entries(from, to, term uint64) []raft.Entry {
	var out []raft.Entry
	for i := from; i <= to; i++ {
		out = append(out, raft.Entry{Index: i, Term: term, Type: raft.EntryCommand, Data: []byte{byte(i)}})
	}
	return out
}

func open(t *testing.T, dir string) *File {
	t.Helper()
	f, err := Open(dir, Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func load(t *testing.T, f *File) raft.Persisted {
	t.Helper()
	p, err := f.Load()
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestReopenRestoresEverything(t *testing.T) {
	dir := t.TempDir()
	f := open(t, dir)
	must(t, f.SaveHardState(raft.HardState{Term: 3, Vote: 2}))
	must(t, f.Append(entries(1, 5, 1)))
	must(t, f.Append(entries(4, 6, 2))) // overwrites 4 and 5
	must(t, f.Close())

	p := load(t, open(t, dir))
	if p.HardState != (raft.HardState{Term: 3, Vote: 2}) {
		t.Fatalf("hard state: %+v", p.HardState)
	}
	if len(p.Entries) != 6 || p.Entries[3].Term != 2 || p.Entries[2].Term != 1 {
		t.Fatalf("log after truncating append: %+v", p.Entries)
	}
}

func TestTornTailIsCutOff(t *testing.T) {
	dir := t.TempDir()
	f := open(t, dir)
	must(t, f.Append(entries(1, 3, 1)))
	must(t, f.Append(entries(4, 5, 1)))
	must(t, f.Close())

	path := filepath.Join(dir, walName)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	// Chop the last record in the middle, as a crash during its write would.
	must(t, os.Truncate(path, info.Size()-7))

	g := open(t, dir)
	if p := load(t, g); len(p.Entries) != 3 {
		t.Fatalf("expected the 3 entries before the torn record, got %d", len(p.Entries))
	}
	must(t, g.Append(entries(4, 4, 2))) // the log is writable again, and the tail is clean
	must(t, g.Close())
	if p := load(t, open(t, dir)); len(p.Entries) != 4 || p.Entries[3].Term != 2 {
		t.Fatalf("append after recovery: %+v", p.Entries)
	}
}

func TestCorruptRecordIsDetected(t *testing.T) {
	dir := t.TempDir()
	f := open(t, dir)
	must(t, f.Append(entries(1, 2, 1)))
	must(t, f.Append(entries(3, 4, 1)))
	must(t, f.Close())
	path := filepath.Join(dir, walName)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)-3] ^= 0xff // flip a bit inside the last record's payload
	must(t, os.WriteFile(path, b, 0o600))
	if p := load(t, open(t, dir)); len(p.Entries) != 2 {
		t.Fatalf("a record with a bad checksum must not be replayed, got %d entries", len(p.Entries))
	}
}

func TestSnapshotCompactsLog(t *testing.T) {
	dir := t.TempDir()
	f := open(t, dir)
	must(t, f.SaveHardState(raft.HardState{Term: 2}))
	must(t, f.Append(entries(1, 10, 1)))
	snap := raft.Snapshot{Index: 6, Term: 1, Membership: raft.Membership{Voters: map[uint64]string{1: "a"}}, Data: []byte("state")}
	must(t, f.SaveSnapshot(snap, false))
	must(t, f.Append(entries(11, 12, 2)))
	must(t, f.Close())

	p := load(t, open(t, dir))
	if p.Snapshot.Index != 6 || string(p.Snapshot.Data) != "state" || !p.Snapshot.Membership.Has(1) {
		t.Fatalf("snapshot: %+v", p.Snapshot)
	}
	if len(p.Entries) != 6 || p.Entries[0].Index != 7 || p.Entries[5].Index != 12 {
		t.Fatalf("log after compaction: first %d, %d entries", p.Entries[0].Index, len(p.Entries))
	}
	if p.HardState.Term != 2 {
		t.Fatalf("hard state lost by compaction: %+v", p.HardState)
	}
	left, err := filepath.Glob(filepath.Join(dir, "snap-*.json"))
	if err != nil || len(left) != 1 {
		t.Fatalf("expected exactly one snapshot file, got %v (%v)", left, err)
	}
}

func TestInstalledSnapshotDiscardsConflictingLog(t *testing.T) {
	dir := t.TempDir()
	f := open(t, dir)
	must(t, f.Append(entries(1, 4, 1)))
	must(t, f.SaveSnapshot(raft.Snapshot{Index: 9, Term: 3, Data: []byte("x")}, true))
	must(t, f.Close())
	p := load(t, open(t, dir))
	if p.Snapshot.Index != 9 || len(p.Entries) != 0 {
		t.Fatalf("discarded log came back: snapshot %d, entries %d", p.Snapshot.Index, len(p.Entries))
	}
}

func TestAppendMustFollowTheLog(t *testing.T) {
	f := open(t, t.TempDir())
	must(t, f.Append(entries(1, 2, 1)))
	if err := f.Append(entries(5, 6, 1)); err == nil {
		t.Fatal("an append that leaves a gap must be refused")
	}
	if p := load(t, f); !slices.Equal(indexes(p.Entries), []uint64{1, 2}) {
		t.Fatalf("a refused append changed the log: %v", indexes(p.Entries))
	}
}

func indexes(es []raft.Entry) []uint64 {
	var out []uint64
	for _, e := range es {
		out = append(out, e.Index)
	}
	return out
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
