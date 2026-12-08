package raft

import (
	"errors"
	"reflect"
	"testing"
)

func TestMemoryStorageInitialState(t *testing.T) {
	s := NewMemoryStorage()

	hs, ents, snap, err := s.Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if !hs.IsEmpty() {
		t.Fatalf("expected empty HardState, got %+v", hs)
	}
	if len(ents) != 0 {
		t.Fatalf("expected 0 entries, got %d", len(ents))
	}
	if snap != nil {
		t.Fatalf("expected nil snapshot, got %+v", snap)
	}

	first, err := s.FirstIndex()
	if err != nil || first != 1 {
		t.Fatalf("FirstIndex() = (%d, %v), want (1, nil)", first, err)
	}
	last, err := s.LastIndex()
	if err != nil || last != 0 {
		t.Fatalf("LastIndex() = (%d, %v), want (0, nil)", last, err)
	}
	term0, err := s.Term(0)
	if err != nil || term0 != 0 {
		t.Fatalf("Term(0) = (%d, %v), want (0, nil)", term0, err)
	}
	if _, err := s.Term(1); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Term(1) error = %v, want ErrUnavailable", err)
	}
}

func TestMemoryStorageSaveLoadAndImmutability(t *testing.T) {
	s := NewMemoryStorage()

	hs := HardState{Term: 3, Vote: 2, Commit: 2}
	inEntries := []Entry{
		{Term: 1, Index: 1, Type: EntryNormal, Data: []byte("k1=v1")},
		{Term: 2, Index: 2, Type: EntryNoOp},
		{Term: 3, Index: 3, Type: EntryConfChange, Data: []byte("add-3")},
	}
	if err := s.Save(hs, inEntries); err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	// Mutating caller slice must not mutate storage.
	inEntries[0].Data[0] = 'X'

	gotHS, gotEntries, _, err := s.Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if !gotHS.Equal(hs) {
		t.Fatalf("Load() hs = %+v, want %+v", gotHS, hs)
	}
	if string(gotEntries[0].Data) != "k1=v1" {
		t.Fatalf("storage mutated by caller: got %q, want %q", gotEntries[0].Data, "k1=v1")
	}

	// Mutating loaded slice must not mutate storage.
	gotEntries[0].Data[0] = 'Y'
	fetched, err := s.Entries(1, 2, 0)
	if err != nil {
		t.Fatalf("Entries(1,2) error = %v", err)
	}
	if string(fetched[0].Data) != "k1=v1" {
		t.Fatalf("storage mutated via Load() result: got %q", fetched[0].Data)
	}
}

func TestMemoryStorageEntriesMaxBytesAndBounds(t *testing.T) {
	s := NewMemoryStorage()
	entries := []Entry{
		{Term: 1, Index: 1, Data: make([]byte, 100)},
		{Term: 1, Index: 2, Data: make([]byte, 100)},
		{Term: 1, Index: 3, Data: make([]byte, 100)},
	}
	if err := s.Save(HardState{}, entries); err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	// Cap smaller than a single entry still returns at least 1 entry.
	got, err := s.Entries(1, 4, 1)
	if err != nil {
		t.Fatalf("Entries(maxBytes=1) error = %v", err)
	}
	if len(got) != 1 || got[0].Index != 1 {
		t.Fatalf("Entries(maxBytes=1) = %+v, want 1 entry (index 1)", got)
	}

	// Cap enough for 2 entries returns exactly 2 entries.
	twoSize := entryEncodedSize(entries[0]) + entryEncodedSize(entries[1])
	got, err = s.Entries(1, 4, twoSize)
	if err != nil {
		t.Fatalf("Entries(twoSize) error = %v", err)
	}
	if len(got) != 2 || got[1].Index != 2 {
		t.Fatalf("Entries(twoSize) len = %d, want 2", len(got))
	}

	// Empty range [2, 2) returns nil without error.
	got, err = s.Entries(2, 2, 0)
	if err != nil || len(got) != 0 {
		t.Fatalf("Entries(2,2) = (%+v, %v), want (nil, nil)", got, err)
	}

	if _, err := s.Entries(3, 2, 0); !errors.Is(err, ErrInvalidEntry) {
		t.Fatalf("Entries(3,2) error = %v, want ErrInvalidEntry", err)
	}
	if _, err := s.Entries(1, 5, 0); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Entries(1,5) error = %v, want ErrUnavailable", err)
	}
	if _, err := s.Entries(0, 2, 0); !errors.Is(err, ErrCompacted) {
		t.Fatalf("Entries(0,2) error = %v, want ErrCompacted", err)
	}
}

func TestMemoryStorageTruncateAndSaveAndOverwrite(t *testing.T) {
	s := NewMemoryStorage()
	initial := []Entry{
		{Term: 1, Index: 1, Data: []byte("a")},
		{Term: 1, Index: 2, Data: []byte("b")},
		{Term: 1, Index: 3, Data: []byte("c")},
	}
	if err := s.Save(HardState{Term: 1}, initial); err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	// Overwrite suffix starting at index 2 via Save.
	if err := s.Save(HardState{Term: 2}, []Entry{
		{Term: 2, Index: 2, Data: []byte("b2")},
	}); err != nil {
		t.Fatalf("Save(overwrite) error = %v", err)
	}
	last, _ := s.LastIndex()
	if last != 2 {
		t.Fatalf("LastIndex() = %d, want 2", last)
	}

	// TruncateAndSave from index 2 with new entries.
	if err := s.TruncateAndSave(HardState{Term: 3, Commit: 2}, 2, []Entry{
		{Term: 3, Index: 2, Data: []byte("b3")},
		{Term: 3, Index: 3, Data: []byte("c3")},
	}); err != nil {
		t.Fatalf("TruncateAndSave() error = %v", err)
	}

	got, err := s.Entries(1, 4, 0)
	if err != nil {
		t.Fatalf("Entries() error = %v", err)
	}
	want := []Entry{
		{Term: 1, Index: 1, Data: []byte("a")},
		{Term: 3, Index: 2, Data: []byte("b3")},
		{Term: 3, Index: 3, Data: []byte("c3")},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Entries() = %+v, want %+v", got, want)
	}

	// Gap error check.
	if err := s.Save(HardState{}, []Entry{{Term: 3, Index: 5}}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Save(gap) error = %v, want ErrUnavailable", err)
	}
	// Non-contiguous entries error check.
	if err := s.Save(HardState{}, []Entry{{Term: 3, Index: 4}, {Term: 3, Index: 6}}); !errors.Is(err, ErrInvalidEntry) {
		t.Fatalf("Save(non-contiguous) error = %v, want ErrInvalidEntry", err)
	}
}

func TestMemoryStorageCompactPrefixAndSnapshot(t *testing.T) {
	s := NewMemoryStorage()
	entries := []Entry{
		{Term: 1, Index: 1, Data: []byte("1")},
		{Term: 2, Index: 2, Data: []byte("2")},
		{Term: 2, Index: 3, Data: []byte("3")},
		{Term: 3, Index: 4, Data: []byte("4")},
	}
	if err := s.Save(HardState{Term: 3, Commit: 3}, entries); err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	if err := s.CompactPrefix(2); err != nil {
		t.Fatalf("CompactPrefix(2) error = %v", err)
	}
	first, _ := s.FirstIndex()
	last, _ := s.LastIndex()
	if first != 3 || last != 4 {
		t.Fatalf("after CompactPrefix(2): first=%d last=%d, want 3..4", first, last)
	}
	term2, err := s.Term(2)
	if err != nil || term2 != 2 {
		t.Fatalf("Term(2) = (%d, %v), want (2, nil)", term2, err)
	}
	if _, err := s.Term(1); !errors.Is(err, ErrCompacted) {
		t.Fatalf("Term(1) error = %v, want ErrCompacted", err)
	}
	if err := s.TruncateSuffix(2); !errors.Is(err, ErrCompacted) {
		t.Fatalf("TruncateSuffix(2) error = %v, want ErrCompacted", err)
	}
	if err := s.CompactPrefix(5); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("CompactPrefix(5) error = %v, want ErrUnavailable", err)
	}

	snap := &Snapshot{
		Metadata: SnapshotMetadata{
			Index: 10,
			Term:  5,
			ConfState: ConfState{
				Voters:   []NodeID{1, 2, 3},
				Learners: []NodeID{4},
			},
		},
		Data: []byte("snap-state"),
	}
	if err := s.SaveSnapshot(snap); err != nil {
		t.Fatalf("SaveSnapshot() error = %v", err)
	}
	snap.Data[0] = 'Z' // ensure snapshot was cloned

	loadedSnap, err := s.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot() error = %v", err)
	}
	if string(loadedSnap.Data) != "snap-state" {
		t.Fatalf("LoadSnapshot().Data = %q, want %q", loadedSnap.Data, "snap-state")
	}
	first, _ = s.FirstIndex()
	last, _ = s.LastIndex()
	if first != 11 || last != 10 {
		t.Fatalf("after SaveSnapshot(10): first=%d last=%d, want 11, 10", first, last)
	}
	term10, err := s.Term(10)
	if err != nil || term10 != 5 {
		t.Fatalf("Term(10) = (%d, %v), want (5, nil)", term10, err)
	}
	// Stale snapshot rejected.
	if err := s.SaveSnapshot(&Snapshot{Metadata: SnapshotMetadata{Index: 9, Term: 4}}); !errors.Is(err, ErrCompacted) {
		t.Fatalf("SaveSnapshot(stale) error = %v, want ErrCompacted", err)
	}
}
