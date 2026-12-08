package raft

import (
	"context"
	"io"
	"time"
)

// Clock abstracts time retrieval so consensus and simulation code remain deterministic.
type Clock interface {
	Now() time.Time
}

// Rand abstracts random integer generation so election jitter and faults can be seeded.
type Rand interface {
	IntN(n int) int
}

// Storage abstracts durable persistence of Raft hard state, log entries, and snapshots.
type Storage interface {
	Load() (HardState, []Entry, *Snapshot, error)
	Save(hs HardState, entries []Entry) error
	TruncateAndSave(hs HardState, truncateFrom uint64, entries []Entry) error
	TruncateSuffix(from uint64) error
	CompactPrefix(to uint64) error
	SaveSnapshot(s *Snapshot) error
	LoadSnapshot() (*Snapshot, error)
	FirstIndex() (uint64, error)
	LastIndex() (uint64, error)
	Term(index uint64) (uint64, error)
	Entries(lo, hi, maxBytes uint64) ([]Entry, error)
}

// Transport abstracts peer-to-peer Raft message and snapshot delivery.
type Transport interface {
	Send(to NodeID, msgs []Message)
	Recv() <-chan Message
	SendSnapshot(to NodeID, r io.Reader) error
}

// Peer defines the synchronous sans-I/O state machine interface driven by tests and the simulator.
type Peer interface {
	ID() NodeID
	Tick()
	Step(msg Message) error
	HasReady() bool
	Ready() Ready
	Advance(rd Ready)
	Status() Status
}

// Node defines the asynchronous goroutine-backed Raft driver API for the server layer.
type Node interface {
	Propose(ctx context.Context, data []byte) (uint64, error)
	ReadIndex(ctx context.Context) (uint64, error)
	ProposeConfChange(ctx context.Context, cc ConfChange) error
	TransferLeadership(ctx context.Context, to NodeID) error
	Ready() <-chan Ready
	Advance()
	Status() Status
	Stop()
}
