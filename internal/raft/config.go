package raft

import (
	"errors"
	"fmt"
	"slices"
)

// Config configures a Raft consensus state machine.
type Config struct {
	// ID is the unique identifier of this node.
	ID NodeID
	// Peers is the initial voter set and must include ID.
	Peers []NodeID
	// ElectionTick is the base election timeout in ticks.
	// The actual timeout is randomized in [ElectionTick, 2*ElectionTick).
	ElectionTick int
	// HeartbeatTick is the interval in ticks at which the leader sends heartbeats.
	HeartbeatTick int
	// PreVote enables the two-phase pre-vote extension to prevent isolated nodes from disrupting the cluster.
	PreVote bool
	// CheckQuorum enables leader quorum checking and follower vote lease protection.
	CheckQuorum bool
	// MaxSizePerMsg limits the total encoded byte size of entries in a single MsgAppend (default 1 MiB).
	MaxSizePerMsg uint64
	// Storage provides durable HardState and log metadata.
	Storage Storage
	// Rand provides deterministic or production randomness for election timeout jitter.
	Rand Rand
}

// Validate checks that all required Config fields and invariants are satisfied.
func (c *Config) Validate() error {
	if c.ID == None {
		return errors.New("raft: config ID must be non-zero")
	}
	if len(c.Peers) == 0 {
		return errors.New("raft: config Peers must not be empty")
	}
	foundSelf := false
	for _, p := range c.Peers {
		if p == None {
			return errors.New("raft: config Peers must not contain None (0)")
		}
		if p == c.ID {
			foundSelf = true
		}
	}
	if !foundSelf {
		return fmt.Errorf("raft: config Peers %v must include self ID %d", c.Peers, c.ID)
	}
	if c.ElectionTick <= 0 {
		return fmt.Errorf("raft: ElectionTick (%d) must be > 0", c.ElectionTick)
	}
	if c.HeartbeatTick <= 0 {
		return fmt.Errorf("raft: HeartbeatTick (%d) must be > 0", c.HeartbeatTick)
	}
	if c.HeartbeatTick >= c.ElectionTick {
		return fmt.Errorf("raft: HeartbeatTick (%d) must be < ElectionTick (%d)", c.HeartbeatTick, c.ElectionTick)
	}
	if c.Storage == nil {
		return errors.New("raft: config Storage must not be nil")
	}
	if c.Rand == nil {
		return errors.New("raft: config Rand must not be nil")
	}
	return nil
}

func normalizePeers(peers []NodeID) ([]NodeID, map[NodeID]bool) {
	seen := make(map[NodeID]bool, len(peers))
	out := make([]NodeID, 0, len(peers))
	for _, p := range peers {
		if !seen[p] {
			seen[p] = true
			out = append(out, p)
		}
	}
	slices.Sort(out)
	return out, seen
}
