package sim

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"kvraft/internal/raft"
)

const defaultTickInterval = 100 * time.Millisecond

// TraceKind categorizes events recorded during a deterministic simulation run.
type TraceKind uint8

const (
	TraceSend TraceKind = iota
	TraceDeliver
	TraceTick
	TraceCrash
	TraceRestart
)

// String returns a human-readable name for TraceKind.
func (k TraceKind) String() string {
	switch k {
	case TraceSend:
		return "Send"
	case TraceDeliver:
		return "Deliver"
	case TraceTick:
		return "Tick"
	case TraceCrash:
		return "Crash"
	case TraceRestart:
		return "Restart"
	default:
		return fmt.Sprintf("TraceKind(%d)", k)
	}
}

// TraceEvent captures a single deterministic simulation event for inspection and reproducibility checks.
type TraceEvent struct {
	At      time.Time
	Kind    TraceKind
	From    raft.NodeID
	To      raft.NodeID
	MsgType raft.MessageType
	Term    uint64
	Index   uint64
	Info    string
}

// NodeFactory constructs a Peer backed by its persisted Storage and a seeded Rand.
type NodeFactory func(id raft.NodeID, storage raft.Storage, rng raft.Rand) raft.Peer

// InvariantChecker validates cluster-wide safety or liveness invariants after each simulation tick.
type InvariantChecker func(c *Cluster) error

// ClusterConfig configures a deterministic simulation Cluster.
type ClusterConfig struct {
	Seed         int64
	TickInterval time.Duration
	Network      NetworkConfig
	DisableTrace bool
}

// Cluster orchestrates multiple sans-I/O Peers in a single-threaded deterministic event loop.
type Cluster struct {
	seed         int64
	tickInterval time.Duration
	disableTrace bool
	clock        *SimClock
	net          *SimNet
	rng          *rand.Rand

	nodeIDs   []raft.NodeID
	nodes     map[raft.NodeID]raft.Peer
	storages  map[raft.NodeID]raft.Storage
	factories map[raft.NodeID]NodeFactory
	crashed   map[raft.NodeID]bool
	applied   map[raft.NodeID][]raft.Entry

	trace    []TraceEvent
	checkers []InvariantChecker
}

// NewCluster creates a deterministic simulation cluster initialized from cfg.Seed.
func NewCluster(cfg ClusterConfig) *Cluster {
	tickInterval := cfg.TickInterval
	if tickInterval <= 0 {
		tickInterval = defaultTickInterval
	}

	rootRNG := rand.New(rand.NewPCG(uint64(cfg.Seed), uint64(cfg.Seed)^0x9e3779b97f4a7c15))
	netRNG := rand.New(rand.NewPCG(rootRNG.Uint64(), rootRNG.Uint64()))
	clock := NewSimClock()

	return &Cluster{
		seed:         cfg.Seed,
		tickInterval: tickInterval,
		disableTrace: cfg.DisableTrace,
		clock:        clock,
		net:          NewSimNet(cfg.Network, clock, netRNG),
		rng:          rootRNG,
		nodes:        make(map[raft.NodeID]raft.Peer),
		storages:     make(map[raft.NodeID]raft.Storage),
		factories:    make(map[raft.NodeID]NodeFactory),
		crashed:      make(map[raft.NodeID]bool),
		applied:      make(map[raft.NodeID][]raft.Entry),
	}
}

func (c *Cluster) nextSubRNG() *rand.Rand {
	return rand.New(rand.NewPCG(c.rng.Uint64(), c.rng.Uint64()))
}

// AddNode registers a node in the cluster and constructs its initial Peer instance.
func (c *Cluster) AddNode(id raft.NodeID, storage raft.Storage, factory NodeFactory) {
	if id == raft.None {
		panic("sim: node id must be non-zero")
	}
	if _, exists := c.nodes[id]; exists {
		panic(fmt.Sprintf("sim: duplicate node id %d", id))
	}
	if storage == nil {
		panic("sim: storage must not be nil")
	}
	if factory == nil {
		panic("sim: factory must not be nil")
	}

	c.storages[id] = storage
	c.factories[id] = factory
	c.nodes[id] = factory(id, storage, c.nextSubRNG())
	c.nodeIDs = append(c.nodeIDs, id)
	slices.Sort(c.nodeIDs)
}

// Clock returns the cluster's virtual clock.
func (c *Cluster) Clock() *SimClock { return c.clock }

// Net returns the cluster's simulated network.
func (c *Cluster) Net() *SimNet { return c.net }

// Node returns the live Peer instance for id, or nil if unknown.
func (c *Cluster) Node(id raft.NodeID) raft.Peer { return c.nodes[id] }

// Storage returns the Storage instance for id, or nil if unknown.
func (c *Cluster) Storage(id raft.NodeID) raft.Storage { return c.storages[id] }

// IsCrashed reports whether node id is currently crashed.
func (c *Cluster) IsCrashed(id raft.NodeID) bool { return c.crashed[id] }

// NodeIDs returns a sorted copy of all registered node IDs.
func (c *Cluster) NodeIDs() []raft.NodeID { return slices.Clone(c.nodeIDs) }

// Trace returns a copy of all recorded simulation trace events.
func (c *Cluster) Trace() []TraceEvent { return slices.Clone(c.trace) }

// AppliedEntries returns a deep copy of all entries applied on node id since its last start/restart.
func (c *Cluster) AppliedEntries(id raft.NodeID) []raft.Entry {
	ents := c.applied[id]
	if len(ents) == 0 {
		return nil
	}
	out := make([]raft.Entry, len(ents))
	for i, e := range ents {
		out[i] = e.Clone()
	}
	return out
}

// Propose submits a normal client command directly to leaderID.
func (c *Cluster) Propose(leaderID raft.NodeID, data []byte) error {
	return c.InjectMessage(raft.Message{
		Type: raft.MsgPropose,
		To:   leaderID,
		Entries: []raft.Entry{{
			Type: raft.EntryNormal,
			Data: slices.Clone(data),
		}},
	})
}

// AddInvariant registers an InvariantChecker evaluated at the end of every Tick.
func (c *Cluster) AddInvariant(fn InvariantChecker) {
	if fn != nil {
		c.checkers = append(c.checkers, fn)
	}
}

func (c *Cluster) recordTrace(ev TraceEvent) {
	if !c.disableTrace {
		c.trace = append(c.trace, ev)
	}
}

// Crash marks node id as crashed so it stops ticking and drops incoming messages until Restart.
func (c *Cluster) Crash(id raft.NodeID) {
	if _, ok := c.nodes[id]; !ok {
		return
	}
	if c.crashed[id] {
		return
	}
	c.crashed[id] = true
	c.recordTrace(TraceEvent{
		At:   c.clock.Now(),
		Kind: TraceCrash,
		From: id,
	})
}

// Restart recreates node id from its persisted Storage and a fresh deterministic RNG.
func (c *Cluster) Restart(id raft.NodeID) {
	factory, ok := c.factories[id]
	if !ok {
		return
	}
	c.crashed[id] = false
	c.applied[id] = nil
	c.nodes[id] = factory(id, c.storages[id], c.nextSubRNG())
	c.recordTrace(TraceEvent{
		At:   c.clock.Now(),
		Kind: TraceRestart,
		From: id,
	})
}

// InjectMessage delivers msg directly to its target node (bypassing network delay) and drains Ready.
func (c *Cluster) InjectMessage(msg raft.Message) error {
	node, ok := c.nodes[msg.To]
	if !ok {
		return fmt.Errorf("sim: unknown target node %d", msg.To)
	}
	if c.crashed[msg.To] {
		return fmt.Errorf("sim: target node %d is crashed", msg.To)
	}
	c.recordTrace(TraceEvent{
		At:      c.clock.Now(),
		Kind:    TraceDeliver,
		From:    msg.From,
		To:      msg.To,
		MsgType: msg.Type,
		Term:    msg.Term,
		Index:   msg.Index,
	})
	if err := node.Step(msg.Clone()); err != nil {
		return err
	}
	return c.drainReady(msg.To)
}

// Tick advances the virtual clock by one TickInterval, delivers due messages, ticks all live nodes,
// persists Ready state, enqueues outbound messages, and checks all registered invariants.
func (c *Cluster) Tick() error {
	c.clock.Advance(c.tickInterval)
	now := c.clock.Now()

	for _, msg := range c.net.DeliverDue(now) {
		node, ok := c.nodes[msg.To]
		if !ok || c.crashed[msg.To] {
			continue
		}
		c.recordTrace(TraceEvent{
			At:      now,
			Kind:    TraceDeliver,
			From:    msg.From,
			To:      msg.To,
			MsgType: msg.Type,
			Term:    msg.Term,
			Index:   msg.Index,
		})
		if err := node.Step(msg); err != nil {
			return fmt.Errorf("sim: node %d step %s: %w", msg.To, msg.Type, err)
		}
		if err := c.drainReady(msg.To); err != nil {
			return err
		}
	}

	for _, id := range c.nodeIDs {
		if c.crashed[id] {
			continue
		}
		c.recordTrace(TraceEvent{
			At:   now,
			Kind: TraceTick,
			From: id,
		})
		c.nodes[id].Tick()
		if err := c.drainReady(id); err != nil {
			return err
		}
	}

	for _, check := range c.checkers {
		if err := check(c); err != nil {
			return err
		}
	}
	return nil
}

// RunTicks executes n simulation ticks, stopping early if any Step, Storage, or Invariant error occurs.
func (c *Cluster) RunTicks(n int) error {
	for i := 0; i < n; i++ {
		if err := c.Tick(); err != nil {
			return err
		}
	}
	return nil
}

// RunDuration advances the simulation in TickInterval steps until at least duration d has elapsed.
func (c *Cluster) RunDuration(d time.Duration) error {
	if d <= 0 {
		return nil
	}
	ticks := int((d + c.tickInterval - 1) / c.tickInterval)
	return c.RunTicks(ticks)
}

func (c *Cluster) drainReady(id raft.NodeID) error {
	node := c.nodes[id]
	storage := c.storages[id]
	now := c.clock.Now()

	for node.HasReady() {
		rd := node.Ready()
		if !rd.Snapshot.IsEmpty() {
			if err := storage.SaveSnapshot(rd.Snapshot); err != nil {
				return fmt.Errorf("sim: node %d save snapshot: %w", id, err)
			}
		}
		if !rd.HardState.IsEmpty() || len(rd.Entries) > 0 {
			if err := storage.Save(rd.HardState, rd.Entries); err != nil {
				return fmt.Errorf("sim: node %d save state: %w", id, err)
			}
		}
		for _, msg := range rd.Messages {
			c.recordTrace(TraceEvent{
				At:      now,
				Kind:    TraceSend,
				From:    msg.From,
				To:      msg.To,
				MsgType: msg.Type,
				Term:    msg.Term,
				Index:   msg.Index,
			})
			c.net.Send(msg)
		}
		for _, e := range rd.CommittedEntries {
			wantIndex := uint64(len(c.applied[id])) + 1
			if e.Index != wantIndex {
				return fmt.Errorf("sim: node %d applied out-of-order entry index %d (want %d)", id, e.Index, wantIndex)
			}
			c.applied[id] = append(c.applied[id], e.Clone())
		}
		node.Advance(rd)
	}
	return nil
}
