package sim

import (
	"bytes"
	"fmt"
	"maps"

	"kvraft/internal/raft"
)

// ElectionSafetyChecker enforces Raft's Election Safety invariant:
// at most one leader can be elected in a given term across the entire cluster history.
type ElectionSafetyChecker struct {
	leadersByTerm map[uint64]raft.NodeID
}

// NewElectionSafetyChecker constructs an ElectionSafetyChecker.
func NewElectionSafetyChecker() *ElectionSafetyChecker {
	return &ElectionSafetyChecker{
		leadersByTerm: make(map[uint64]raft.NodeID),
	}
}

// Check inspects every live node in c and verifies no two distinct nodes claim leadership in the same term.
func (e *ElectionSafetyChecker) Check(c *Cluster) error {
	for _, id := range c.NodeIDs() {
		if c.IsCrashed(id) {
			continue
		}
		st := c.Node(id).Status()
		if st.Role != raft.RoleLeader {
			continue
		}
		if st.Term == 0 {
			return fmt.Errorf("sim: node %d became leader in invalid term 0", st.ID)
		}
		if prev, exists := e.leadersByTerm[st.Term]; exists && prev != st.ID {
			return fmt.Errorf("sim: election safety violated in term %d: leaders %d and %d", st.Term, prev, st.ID)
		}
		e.leadersByTerm[st.Term] = st.ID
	}
	return nil
}

// LeadersByTerm returns a copy of the recorded term-to-leader mapping.
func (e *ElectionSafetyChecker) LeadersByTerm() map[uint64]raft.NodeID {
	return maps.Clone(e.leadersByTerm)
}

type leaderTermKey struct {
	id   raft.NodeID
	term uint64
}

// RaftInvariantChecker validates all five core Raft safety invariants on every simulation tick:
//  1. Election Safety
//  2. Leader Append-Only
//  3. Log Matching
//  4. Leader Completeness
//  5. State Machine Safety
type RaftInvariantChecker struct {
	election         *ElectionSafetyChecker
	leaderLogs       map[leaderTermKey][]raft.Entry
	appliedByIndex   map[uint64]raft.Entry
	committedByIndex map[uint64]raft.Entry
	committedAtTerm  map[uint64]uint64
}

// NewRaftInvariantChecker constructs a RaftInvariantChecker tracking all 5 Raft invariants.
func NewRaftInvariantChecker() *RaftInvariantChecker {
	return &RaftInvariantChecker{
		election:         NewElectionSafetyChecker(),
		leaderLogs:       make(map[leaderTermKey][]raft.Entry),
		appliedByIndex:   make(map[uint64]raft.Entry),
		committedByIndex: make(map[uint64]raft.Entry),
		committedAtTerm:  make(map[uint64]uint64),
	}
}

// LeadersByTerm returns a copy of the recorded term-to-leader mapping.
func (r *RaftInvariantChecker) LeadersByTerm() map[uint64]raft.NodeID {
	return r.election.LeadersByTerm()
}

// Check runs all 5 Raft invariant checks against the live cluster state.
func (r *RaftInvariantChecker) Check(c *Cluster) error {
	// 1. Election Safety.
	if err := r.election.Check(c); err != nil {
		return err
	}

	ids := c.NodeIDs()
	logs := make(map[raft.NodeID][]raft.Entry, len(ids))
	statuses := make(map[raft.NodeID]raft.Status, len(ids))

	for _, id := range ids {
		if c.IsCrashed(id) {
			continue
		}
		st := c.Node(id).Status()
		statuses[id] = st
		_, ents, _, err := c.Storage(id).Load()
		if err != nil {
			return fmt.Errorf("sim: invariant check failed loading storage for node %d: %w", id, err)
		}
		logs[id] = ents

		// 5. State Machine Safety & track committed entries.
		for _, e := range c.AppliedEntries(id) {
			if prev, ok := r.appliedByIndex[e.Index]; ok {
				if !entriesEqual(prev, e) {
					return fmt.Errorf("sim: state machine safety violated at index %d (node %d): prev=%+v cur=%+v",
						e.Index, id, prev, e)
				}
			} else {
				r.appliedByIndex[e.Index] = e.Clone()
			}

			if prev, ok := r.committedByIndex[e.Index]; !ok {
				r.committedByIndex[e.Index] = e.Clone()
			} else if !entriesEqual(prev, e) {
				return fmt.Errorf("sim: committed entry mismatch at index %d (node %d)", e.Index, id)
			}
		}

		// Record committed entries & earliest term observed on a leader for Leader Completeness.
		if st.Role == raft.RoleLeader {
			for _, e := range ents {
				if e.Index > st.Commit {
					break
				}
				if prev, ok := r.committedByIndex[e.Index]; !ok {
					r.committedByIndex[e.Index] = e.Clone()
				} else if !entriesEqual(prev, e) {
					return fmt.Errorf("sim: committed entry mismatch at index %d on leader %d", e.Index, id)
				}
				if prevTerm, ok := r.committedAtTerm[e.Index]; !ok || st.Term < prevTerm {
					r.committedAtTerm[e.Index] = st.Term
				}
			}
		}
	}

	// 2. Leader Append-Only.
	for _, id := range ids {
		if c.IsCrashed(id) {
			continue
		}
		st := statuses[id]
		if st.Role != raft.RoleLeader {
			continue
		}
		ents := logs[id]
		key := leaderTermKey{id: id, term: st.Term}
		prev := r.leaderLogs[key]
		if len(ents) < len(prev) {
			return fmt.Errorf("sim: leader append-only violated on node %d term %d: len shrank %d -> %d",
				id, st.Term, len(prev), len(ents))
		}
		for i := range prev {
			if !entriesEqual(prev[i], ents[i]) {
				return fmt.Errorf("sim: leader append-only violated on node %d term %d at index %d",
					id, st.Term, prev[i].Index)
			}
		}
		cloned := make([]raft.Entry, len(ents))
		for i, e := range ents {
			cloned[i] = e.Clone()
		}
		r.leaderLogs[key] = cloned
	}

	// 3. Log Matching across every pair of live nodes.
	for i := 0; i < len(ids); i++ {
		idA := ids[i]
		if c.IsCrashed(idA) {
			continue
		}
		for j := i + 1; j < len(ids); j++ {
			idB := ids[j]
			if c.IsCrashed(idB) {
				continue
			}
			if err := checkLogMatchingPair(idA, logs[idA], idB, logs[idB]); err != nil {
				return err
			}
		}
	}

	// 4. Leader Completeness: every committed entry must exist in every leader of >= commit term.
	for _, id := range ids {
		if c.IsCrashed(id) {
			continue
		}
		st := statuses[id]
		if st.Role != raft.RoleLeader {
			continue
		}
		ents := logs[id]
		for idx, commitTerm := range r.committedAtTerm {
			if st.Term < commitTerm {
				continue
			}
			want := r.committedByIndex[idx]
			if idx == 0 || int(idx) > len(ents) || !entriesEqual(ents[idx-1], want) {
				return fmt.Errorf("sim: leader completeness violated on leader %d (term %d): missing or mismatched entry at index %d (committed at term %d)",
					id, st.Term, idx, commitTerm)
			}
		}
	}

	return nil
}

func checkLogMatchingPair(idA raft.NodeID, logA []raft.Entry, idB raft.NodeID, logB []raft.Entry) error {
	limit := min(len(logA), len(logB))
	matchedUpTo := -1
	for k := limit - 1; k >= 0; k-- {
		if logA[k].Index == logB[k].Index && logA[k].Term == logB[k].Term {
			matchedUpTo = k
			break
		}
	}
	for k := 0; k <= matchedUpTo; k++ {
		if !entriesEqual(logA[k], logB[k]) {
			return fmt.Errorf("sim: log matching violated between node %d and node %d at index %d (common prefix up to %d)",
				idA, idB, logA[k].Index, logA[matchedUpTo].Index)
		}
	}
	return nil
}

func entriesEqual(a, b raft.Entry) bool {
	return a.Term == b.Term &&
		a.Index == b.Index &&
		a.Type == b.Type &&
		bytes.Equal(a.Data, b.Data)
}
