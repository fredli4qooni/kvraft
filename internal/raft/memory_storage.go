package raft

import (
	"fmt"
	"sync"
)

// MemoryStorage is a thread-safe in-memory implementation of Storage.
//
// entries[0] is always a sentinel entry holding (snapshot.Metadata.Index, snapshot.Metadata.Term)
// so that FirstIndex is entries[0].Index + 1 and LastIndex is entries[0].Index + uint64(len(entries)-1).
type MemoryStorage struct {
	mu        sync.RWMutex
	hardState HardState
	snapshot  *Snapshot
	entries   []Entry
}

// NewMemoryStorage creates an initialized MemoryStorage with sentinel index 0.
func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{
		entries: make([]Entry, 1),
	}
}

func (m *MemoryStorage) offset() uint64 {
	return m.entries[0].Index
}

func (m *MemoryStorage) lastIndexLocked() uint64 {
	return m.entries[0].Index + uint64(len(m.entries)-1)
}

// Load returns a deep copy of the persisted hard state, log entries (excluding sentinel), and snapshot.
func (m *MemoryStorage) Load() (HardState, []Entry, *Snapshot, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var entries []Entry
	if len(m.entries) > 1 {
		entries = make([]Entry, len(m.entries)-1)
		for i, e := range m.entries[1:] {
			entries[i] = e.Clone()
		}
	}
	return m.hardState, entries, m.snapshot.Clone(), nil
}

// Save updates HardState (when non-empty) and appends or overwrites contiguous log entries.
func (m *MemoryStorage) Save(hs HardState, entries []Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.saveLocked(hs, entries)
}

// TruncateAndSave atomically truncates entries from truncateFrom onward and saves hs and entries.
func (m *MemoryStorage) TruncateAndSave(hs HardState, truncateFrom uint64, entries []Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if err := m.truncateSuffixLocked(truncateFrom); err != nil {
		return err
	}
	return m.saveLocked(hs, entries)
}

func (m *MemoryStorage) saveLocked(hs HardState, entries []Entry) error {
	if len(entries) > 0 {
		for i := 1; i < len(entries); i++ {
			if entries[i].Index != entries[i-1].Index+1 {
				return fmt.Errorf("%w: non-contiguous entries at index %d and %d",
					ErrInvalidEntry, entries[i-1].Index, entries[i].Index)
			}
		}

		offset := m.offset()
		last := entries[len(entries)-1].Index
		if last > offset {
			if entries[0].Index <= offset {
				entries = entries[offset-entries[0].Index+1:]
			}
			first := entries[0].Index
			lastExisting := m.lastIndexLocked()
			if first > lastExisting+1 {
				return fmt.Errorf("%w: gap between last index %d and new first index %d",
					ErrUnavailable, lastExisting, first)
			}
			if first <= lastExisting {
				m.entries = m.entries[:first-offset]
			}
			for _, e := range entries {
				m.entries = append(m.entries, e.Clone())
			}
		}
	}

	if !hs.IsEmpty() {
		m.hardState = hs
	}
	return nil
}

// TruncateSuffix removes all log entries with index >= from.
func (m *MemoryStorage) TruncateSuffix(from uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.truncateSuffixLocked(from)
}

func (m *MemoryStorage) truncateSuffixLocked(from uint64) error {
	offset := m.offset()
	if from <= offset {
		return ErrCompacted
	}
	if from <= m.lastIndexLocked() {
		m.entries = m.entries[:from-offset]
	}
	return nil
}

// CompactPrefix discards log entries up to and including index to, preserving the sentinel term/index.
func (m *MemoryStorage) CompactPrefix(to uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	offset := m.offset()
	if to < offset {
		return ErrCompacted
	}
	if to == offset {
		return nil
	}
	if to > m.lastIndexLocked() {
		return ErrUnavailable
	}

	idx := to - offset
	sentinel := Entry{
		Index: m.entries[idx].Index,
		Term:  m.entries[idx].Term,
	}
	remaining := make([]Entry, 1+len(m.entries[idx+1:]))
	remaining[0] = sentinel
	for i, e := range m.entries[idx+1:] {
		remaining[i+1] = e
	}
	m.entries = remaining
	return nil
}

// SaveSnapshot stores a deep copy of s and resets the log sentinel to s.Metadata.
func (m *MemoryStorage) SaveSnapshot(s *Snapshot) error {
	if s == nil {
		return fmt.Errorf("%w: nil snapshot", ErrInvalidEntry)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if s.Metadata.Index < m.offset() {
		return ErrCompacted
	}

	m.snapshot = s.Clone()
	m.entries = []Entry{{
		Index: s.Metadata.Index,
		Term:  s.Metadata.Term,
	}}
	return nil
}

// LoadSnapshot returns a deep copy of the latest persisted snapshot, or nil if none exists.
func (m *MemoryStorage) LoadSnapshot() (*Snapshot, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.snapshot.Clone(), nil
}

// FirstIndex returns the index of the first log entry potentially available via Entries.
func (m *MemoryStorage) FirstIndex() (uint64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.offset() + 1, nil
}

// LastIndex returns the index of the last log entry available in storage.
func (m *MemoryStorage) LastIndex() (uint64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.lastIndexLocked(), nil
}

// Term returns the term of the entry at index (including the compacted sentinel index).
func (m *MemoryStorage) Term(index uint64) (uint64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	offset := m.offset()
	if index < offset {
		return 0, ErrCompacted
	}
	if index > m.lastIndexLocked() {
		return 0, ErrUnavailable
	}
	return m.entries[index-offset].Term, nil
}

// Entries returns a deep copy of log entries in [lo, hi), capped at maxBytes when maxBytes > 0.
func (m *MemoryStorage) Entries(lo, hi, maxBytes uint64) ([]Entry, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if lo > hi {
		return nil, fmt.Errorf("%w: lo (%d) > hi (%d)", ErrInvalidEntry, lo, hi)
	}
	offset := m.offset()
	if lo <= offset {
		return nil, ErrCompacted
	}
	if hi > m.lastIndexLocked()+1 {
		return nil, ErrUnavailable
	}
	if lo == hi {
		return nil, nil
	}

	slice := m.entries[lo-offset : hi-offset]
	var totalBytes uint64
	limit := len(slice)
	if maxBytes > 0 {
		for i, e := range slice {
			sz := entryEncodedSize(e)
			if i > 0 && totalBytes+sz > maxBytes {
				limit = i
				break
			}
			totalBytes += sz
		}
	}

	out := make([]Entry, limit)
	for i := 0; i < limit; i++ {
		out[i] = slice[i].Clone()
	}
	return out, nil
}

func entryEncodedSize(e Entry) uint64 {
	return entryFrameHeaderSize + entryPayloadHeaderSize + uint64(len(e.Data))
}
