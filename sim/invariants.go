package sim

import (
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
