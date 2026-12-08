package raft

import (
	"errors"
	"fmt"
	"slices"
)

var (
	// ErrCompacted is returned when requested log entries or indexes have already been compacted.
	ErrCompacted = errors.New("raft: requested index is unavailable due to compaction")
	// ErrUnavailable is returned when requested log entries are not yet present in storage.
	ErrUnavailable = errors.New("raft: requested entry at index is unavailable")
	// ErrSnapshotTemporarilyUnavailable is returned when a snapshot is temporarily unavailable.
	ErrSnapshotTemporarilyUnavailable = errors.New("raft: snapshot is temporarily unavailable")
	// ErrInvalidEntry is returned when an entry or index range violates storage invariants.
	ErrInvalidEntry = errors.New("raft: invalid entry or index range")
	// ErrCorruptedData is returned when persisted or framed binary data fails validation or CRC checks.
	ErrCorruptedData = errors.New("raft: corrupted data")
	// ErrNotLeader is returned when a leader-only operation is submitted to a non-leader node.
	ErrNotLeader = errors.New("raft: node is not leader")
)

// NodeID uniquely identifies a node in the cluster.
type NodeID uint64

// None represents the absence of a node (e.g. no vote cast or no known leader).
const None NodeID = 0

// Role represents the consensus role of a Raft node.
type Role uint8

const (
	RoleFollower Role = iota
	RolePreCandidate
	RoleCandidate
	RoleLeader
)

// String returns a human-readable name for the role.
func (r Role) String() string {
	switch r {
	case RoleFollower:
		return "Follower"
	case RolePreCandidate:
		return "PreCandidate"
	case RoleCandidate:
		return "Candidate"
	case RoleLeader:
		return "Leader"
	default:
		return fmt.Sprintf("Role(%d)", r)
	}
}

// EntryType identifies the kind of Raft log entry.
type EntryType uint8

const (
	EntryNormal EntryType = iota
	EntryConfChange
	EntryNoOp
)

// String returns a human-readable name for the entry type.
func (t EntryType) String() string {
	switch t {
	case EntryNormal:
		return "Normal"
	case EntryConfChange:
		return "ConfChange"
	case EntryNoOp:
		return "NoOp"
	default:
		return fmt.Sprintf("EntryType(%d)", t)
	}
}

// Entry represents a single entry in the replicated Raft log.
type Entry struct {
	Term  uint64
	Index uint64
	Type  EntryType
	Data  []byte
}

// Clone returns a deep copy of the entry.
func (e Entry) Clone() Entry {
	cloned := e
	cloned.Data = slices.Clone(e.Data)
	return cloned
}

// HardState holds the persistent consensus metadata for a Raft node.
type HardState struct {
	Term   uint64
	Vote   NodeID
	Commit uint64
}

// IsEmpty reports whether all fields of HardState are zero.
func (hs HardState) IsEmpty() bool {
	return hs.Term == 0 && hs.Vote == None && hs.Commit == 0
}

// Equal reports whether two HardState values are identical.
func (hs HardState) Equal(other HardState) bool {
	return hs.Term == other.Term && hs.Vote == other.Vote && hs.Commit == other.Commit
}

// ConfState records the voter and learner membership sets of the cluster.
type ConfState struct {
	Voters   []NodeID
	Learners []NodeID
}

// Clone returns a deep copy of the configuration state.
func (cs ConfState) Clone() ConfState {
	return ConfState{
		Voters:   slices.Clone(cs.Voters),
		Learners: slices.Clone(cs.Learners),
	}
}

// SnapshotMetadata describes the log position and cluster configuration covered by a snapshot.
type SnapshotMetadata struct {
	Index     uint64
	Term      uint64
	ConfState ConfState
}

// Snapshot holds a point-in-time state machine snapshot and its metadata.
type Snapshot struct {
	Metadata SnapshotMetadata
	Data     []byte
}

// IsEmpty reports whether the snapshot has no metadata index and no payload.
func (s *Snapshot) IsEmpty() bool {
	return s == nil || (s.Metadata.Index == 0 && s.Metadata.Term == 0 && len(s.Data) == 0 &&
		len(s.Metadata.ConfState.Voters) == 0 && len(s.Metadata.ConfState.Learners) == 0)
}

// Clone returns a deep copy of the snapshot, or nil if the receiver is nil.
func (s *Snapshot) Clone() *Snapshot {
	if s == nil {
		return nil
	}
	return &Snapshot{
		Metadata: SnapshotMetadata{
			Index:     s.Metadata.Index,
			Term:      s.Metadata.Term,
			ConfState: s.Metadata.ConfState.Clone(),
		},
		Data: slices.Clone(s.Data),
	}
}

// MessageType identifies the type of Raft or harness message.
type MessageType uint8

const (
	MsgHup MessageType = iota
	MsgBeat
	MsgPreVote
	MsgPreVoteResp
	MsgRequestVote
	MsgRequestVoteResp
	MsgAppend
	MsgAppendResp
	MsgHeartbeat
	MsgHeartbeatResp
	MsgInstallSnapshot
	MsgInstallSnapshotResp
	MsgTimeoutNow
	MsgReadIndex
	MsgReadIndexResp
	MsgPropose
	MsgCustom
)

// String returns a human-readable name for the message type.
func (mt MessageType) String() string {
	switch mt {
	case MsgHup:
		return "MsgHup"
	case MsgBeat:
		return "MsgBeat"
	case MsgPreVote:
		return "MsgPreVote"
	case MsgPreVoteResp:
		return "MsgPreVoteResp"
	case MsgRequestVote:
		return "MsgRequestVote"
	case MsgRequestVoteResp:
		return "MsgRequestVoteResp"
	case MsgAppend:
		return "MsgAppend"
	case MsgAppendResp:
		return "MsgAppendResp"
	case MsgHeartbeat:
		return "MsgHeartbeat"
	case MsgHeartbeatResp:
		return "MsgHeartbeatResp"
	case MsgInstallSnapshot:
		return "MsgInstallSnapshot"
	case MsgInstallSnapshotResp:
		return "MsgInstallSnapshotResp"
	case MsgTimeoutNow:
		return "MsgTimeoutNow"
	case MsgReadIndex:
		return "MsgReadIndex"
	case MsgReadIndexResp:
		return "MsgReadIndexResp"
	case MsgPropose:
		return "MsgPropose"
	case MsgCustom:
		return "MsgCustom"
	default:
		return fmt.Sprintf("MessageType(%d)", mt)
	}
}

// Message represents an RPC or local event passed into and out of the Raft state machine.
type Message struct {
	Type          MessageType
	From          NodeID
	To            NodeID
	Term          uint64
	LogTerm       uint64
	Index         uint64
	Entries       []Entry
	Commit        uint64
	Reject        bool
	ConflictTerm  uint64
	ConflictIndex uint64
	Snapshot      *Snapshot
	Context       []byte
}

// Clone returns a deep copy of the message, isolating all slice and pointer fields.
func (m Message) Clone() Message {
	cloned := m
	if m.Entries != nil {
		cloned.Entries = make([]Entry, len(m.Entries))
		for i, e := range m.Entries {
			cloned.Entries[i] = e.Clone()
		}
	}
	if m.Snapshot != nil {
		cloned.Snapshot = m.Snapshot.Clone()
	}
	cloned.Context = slices.Clone(m.Context)
	return cloned
}

// ReadState records a linearizable read index confirmed for a client request context.
type ReadState struct {
	Index      uint64
	RequestCtx []byte
}

// Ready bundles state updates, entries to persist/apply, and messages produced by the Raft core.
type Ready struct {
	HardState        HardState
	Entries          []Entry
	CommittedEntries []Entry
	Messages         []Message
	Snapshot         *Snapshot
	ReadStates       []ReadState
	MustSync         bool
}

// IsEmpty reports whether Ready contains no state, entries, snapshot, read states, or messages to process.
func (rd Ready) IsEmpty() bool {
	return rd.HardState.IsEmpty() &&
		len(rd.Entries) == 0 &&
		len(rd.CommittedEntries) == 0 &&
		len(rd.Messages) == 0 &&
		rd.Snapshot.IsEmpty() &&
		len(rd.ReadStates) == 0
}

// ConfChangeType identifies the membership mutation to perform.
type ConfChangeType uint8

const (
	ConfChangeAddNode ConfChangeType = iota
	ConfChangeRemoveNode
	ConfChangeAddLearnerNode
	ConfChangePromoteLearner
)

// ConfChange describes a cluster membership change proposed through the Raft log.
type ConfChange struct {
	Type    ConfChangeType
	NodeID  NodeID
	Context []byte
}

// Status reports a point-in-time snapshot of a Raft node's internal state.
type Status struct {
	ID      NodeID
	Role    Role
	Term    uint64
	Lead    NodeID
	Commit  uint64
	Applied uint64
}
