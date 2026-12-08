package raft

import "fmt"

// unstable holds log entries that have not yet been persisted to Storage.
type unstable struct {
	entries []Entry
	offset  uint64
}

func (u *unstable) maybeLastIndex() (uint64, bool) {
	if len(u.entries) == 0 {
		return 0, false
	}
	return u.offset + uint64(len(u.entries)) - 1, true
}

func (u *unstable) maybeTerm(i uint64) (uint64, bool) {
	if i < u.offset {
		return 0, false
	}
	last, ok := u.maybeLastIndex()
	if !ok || i > last {
		return 0, false
	}
	return u.entries[i-u.offset].Term, true
}

func (u *unstable) truncateAndAppend(ents []Entry) {
	if len(ents) == 0 {
		return
	}
	after := ents[0].Index
	switch {
	case after == u.offset+uint64(len(u.entries)):
		for _, e := range ents {
			u.entries = append(u.entries, e.Clone())
		}
	case after <= u.offset:
		u.offset = after
		u.entries = cloneEntries(ents)
	default:
		u.entries = u.entries[:after-u.offset]
		for _, e := range ents {
			u.entries = append(u.entries, e.Clone())
		}
	}
}

func (u *unstable) stableTo(i, t uint64) {
	gt, ok := u.maybeTerm(i)
	if !ok || gt != t {
		return
	}
	if i >= u.offset {
		n := i + 1 - u.offset
		remaining := u.entries[n:]
		if len(remaining) == 0 {
			u.entries = nil
		} else {
			u.entries = cloneEntries(remaining)
		}
		u.offset = i + 1
	}
}

func (u *unstable) slice(lo, hi uint64) []Entry {
	if lo >= hi {
		return nil
	}
	return cloneEntries(u.entries[lo-u.offset : hi-u.offset])
}

func cloneEntries(ents []Entry) []Entry {
	if len(ents) == 0 {
		return nil
	}
	out := make([]Entry, len(ents))
	for i, e := range ents {
		out[i] = e.Clone()
	}
	return out
}

// raftLog manages the combined durable (Storage) and volatile (unstable) Raft log.
type raftLog struct {
	storage   Storage
	unstable  unstable
	committed uint64
	applied   uint64
}

func newRaftLog(storage Storage) (*raftLog, error) {
	firstIdx, err := storage.FirstIndex()
	if err != nil {
		return nil, err
	}
	lastIdx, err := storage.LastIndex()
	if err != nil {
		return nil, err
	}
	return &raftLog{
		storage: storage,
		unstable: unstable{
			offset: lastIdx + 1,
		},
		committed: firstIdx - 1,
		applied:   firstIdx - 1,
	}, nil
}

func (l *raftLog) firstIndex() uint64 {
	firstIdx, err := l.storage.FirstIndex()
	if err != nil {
		panic(fmt.Sprintf("raft: storage.FirstIndex failed: %v", err))
	}
	return firstIdx
}

func (l *raftLog) lastIndex() uint64 {
	if i, ok := l.unstable.maybeLastIndex(); ok {
		return i
	}
	lastIdx, err := l.storage.LastIndex()
	if err != nil {
		panic(fmt.Sprintf("raft: storage.LastIndex failed: %v", err))
	}
	return lastIdx
}

func (l *raftLog) lastTerm() uint64 {
	t, err := l.term(l.lastIndex())
	if err != nil {
		panic(fmt.Sprintf("raft: unexpected error reading lastTerm at %d: %v", l.lastIndex(), err))
	}
	return t
}

func (l *raftLog) term(i uint64) (uint64, error) {
	dummyIdx := l.firstIndex() - 1
	if i < dummyIdx {
		return 0, ErrCompacted
	}
	if i > l.lastIndex() {
		return 0, ErrUnavailable
	}
	if t, ok := l.unstable.maybeTerm(i); ok {
		return t, nil
	}
	return l.storage.Term(i)
}

func (l *raftLog) matchTerm(i, term uint64) bool {
	t, err := l.term(i)
	return err == nil && t == term
}

func (l *raftLog) findConflict(ents []Entry) uint64 {
	for _, e := range ents {
		if !l.matchTerm(e.Index, e.Term) {
			return e.Index
		}
	}
	return 0
}

func (l *raftLog) maybeAppend(prevIndex, prevTerm, committed uint64, ents ...Entry) (uint64, bool) {
	if !l.matchTerm(prevIndex, prevTerm) {
		return 0, false
	}

	lastNew := prevIndex + uint64(len(ents))
	if ci := l.findConflict(ents); ci != 0 {
		if ci <= l.committed {
			panic(fmt.Sprintf("raft: conflict at index %d <= committed %d", ci, l.committed))
		}
		offset := prevIndex + 1
		l.unstable.truncateAndAppend(ents[ci-offset:])
	}
	l.commitTo(min(committed, lastNew))
	return lastNew, true
}

func (l *raftLog) append(ents ...Entry) uint64 {
	if len(ents) == 0 {
		return l.lastIndex()
	}
	if after := ents[0].Index - 1; after < l.committed {
		panic(fmt.Sprintf("raft: append after(%d) < committed(%d)", after, l.committed))
	}
	l.unstable.truncateAndAppend(ents)
	return l.lastIndex()
}

func (l *raftLog) unstableEntries() []Entry {
	return cloneEntries(l.unstable.entries)
}

func (l *raftLog) hasUnstableEntries() bool {
	return len(l.unstable.entries) > 0
}

func (l *raftLog) nextEntries() []Entry {
	off := max(l.applied+1, l.firstIndex())
	if l.committed+1 <= off {
		return nil
	}
	ents, err := l.slice(off, l.committed+1, 0)
	if err != nil {
		panic(fmt.Sprintf("raft: unexpected error getting nextEntries [%d, %d): %v", off, l.committed+1, err))
	}
	return ents
}

func (l *raftLog) hasNextEntries() bool {
	off := max(l.applied+1, l.firstIndex())
	return l.committed+1 > off
}

func (l *raftLog) entries(lo, maxBytes uint64) ([]Entry, error) {
	last := l.lastIndex()
	if lo > last {
		return nil, nil
	}
	return l.slice(lo, last+1, maxBytes)
}

func (l *raftLog) slice(lo, hi, maxBytes uint64) ([]Entry, error) {
	if lo > hi {
		return nil, fmt.Errorf("%w: lo (%d) > hi (%d)", ErrInvalidEntry, lo, hi)
	}
	if lo < l.firstIndex() {
		return nil, ErrCompacted
	}
	if hi > l.lastIndex()+1 {
		return nil, ErrUnavailable
	}
	if lo == hi {
		return nil, nil
	}

	var ents []Entry
	if lo < l.unstable.offset {
		storedHi := min(hi, l.unstable.offset)
		stored, err := l.storage.Entries(lo, storedHi, maxBytes)
		if err != nil {
			return nil, err
		}
		ents = stored
		if uint64(len(stored)) < storedHi-lo {
			return ents, nil
		}
	}

	if hi > l.unstable.offset {
		uLo := max(lo, l.unstable.offset)
		uEnts := l.unstable.slice(uLo, hi)
		if len(ents) == 0 {
			ents = uEnts
		} else {
			ents = append(ents, uEnts...)
		}
	}

	if maxBytes > 0 && len(ents) > 1 {
		var total uint64
		for i, e := range ents {
			sz := entryEncodedSize(e)
			if i > 0 && total+sz > maxBytes {
				return ents[:i], nil
			}
			total += sz
		}
	}
	return ents, nil
}

func (l *raftLog) commitTo(to uint64) {
	if to > l.committed {
		if to > l.lastIndex() {
			panic(fmt.Sprintf("raft: commitTo(%d) out of range [lastIndex=%d]", to, l.lastIndex()))
		}
		l.committed = to
	}
}

func (l *raftLog) appliedTo(i uint64) {
	if i == 0 {
		return
	}
	if i > l.committed || i < l.applied {
		panic(fmt.Sprintf("raft: appliedTo(%d) out of range [applied=%d, committed=%d]", i, l.applied, l.committed))
	}
	l.applied = i
}

func (l *raftLog) stableTo(i, t uint64) {
	l.unstable.stableTo(i, t)
}

func (l *raftLog) findFirstIndexOfTerm(term, hintIdx uint64) uint64 {
	first := l.firstIndex()
	idx := min(hintIdx, l.lastIndex())
	for idx > first {
		t, err := l.term(idx - 1)
		if err != nil || t != term {
			break
		}
		idx--
	}
	return idx
}

func (l *raftLog) findLastIndexOfTerm(term uint64) (uint64, bool) {
	first := l.firstIndex()
	for idx := l.lastIndex(); idx >= first; idx-- {
		t, err := l.term(idx)
		if err != nil {
			return 0, false
		}
		if t == term {
			return idx, true
		}
		if t < term {
			return 0, false
		}
	}
	return 0, false
}
