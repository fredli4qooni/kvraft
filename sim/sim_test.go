package sim

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"kvraft/internal/raft"
)

// dummyPeer is a minimal deterministic sans-I/O Peer used to verify the M0 simulator harness.
// It exchanges ping/pong MsgCustom messages and persists progress in Storage.
type dummyPeer struct {
	id         raft.NodeID
	peers      []raft.NodeID
	storage    raft.Storage
	rng        raft.Rand
	ticks      uint64
	seq        uint64
	pongs      uint64
	lastIndex  uint64
	dirtyState bool
	pendingEnt []raft.Entry
	outbound   []raft.Message
}

func newDummyPeerFactory(allIDs []raft.NodeID) NodeFactory {
	return func(id raft.NodeID, storage raft.Storage, rng raft.Rand) raft.Peer {
		hs, _, _, err := storage.Load()
		if err != nil {
			panic(err)
		}
		lastIdx, err := storage.LastIndex()
		if err != nil {
			panic(err)
		}
		var peers []raft.NodeID
		for _, pid := range allIDs {
			if pid != id {
				peers = append(peers, pid)
			}
		}
		return &dummyPeer{
			id:        id,
			peers:     peers,
			storage:   storage,
			rng:       rng,
			pongs:     hs.Commit,
			lastIndex: lastIdx,
		}
	}
}

func (p *dummyPeer) ID() raft.NodeID { return p.id }

func (p *dummyPeer) Tick() {
	p.ticks++
	if len(p.peers) == 0 || p.ticks%3 != 0 {
		return
	}
	target := p.peers[p.rng.IntN(len(p.peers))]
	p.seq++
	p.outbound = append(p.outbound, raft.Message{
		Type:    raft.MsgCustom,
		From:    p.id,
		To:      target,
		Term:    1,
		Index:   p.seq,
		Context: []byte("ping"),
	})
}

func (p *dummyPeer) Step(msg raft.Message) error {
	if msg.Type != raft.MsgCustom {
		return nil
	}
	switch string(msg.Context) {
	case "ping":
		p.outbound = append(p.outbound, raft.Message{
			Type:    raft.MsgCustom,
			From:    p.id,
			To:      msg.From,
			Term:    msg.Term,
			Index:   msg.Index,
			Context: []byte("pong"),
		})
	case "pong":
		p.pongs++
		p.lastIndex++
		p.dirtyState = true
		p.pendingEnt = append(p.pendingEnt, raft.Entry{
			Term:  msg.Term,
			Index: p.lastIndex,
			Type:  raft.EntryNormal,
			Data:  []byte(fmt.Sprintf("pong-from-%d-seq-%d", msg.From, msg.Index)),
		})
	}
	return nil
}

func (p *dummyPeer) HasReady() bool {
	return p.dirtyState || len(p.pendingEnt) > 0 || len(p.outbound) > 0
}

func (p *dummyPeer) Ready() raft.Ready {
	var rd raft.Ready
	if p.dirtyState {
		rd.HardState = raft.HardState{Term: 1, Vote: p.id, Commit: p.pongs}
	}
	if len(p.pendingEnt) > 0 {
		rd.Entries = p.pendingEnt
	}
	if len(p.outbound) > 0 {
		rd.Messages = p.outbound
	}
	return rd
}

func (p *dummyPeer) Advance(rd raft.Ready) {
	p.dirtyState = false
	p.pendingEnt = nil
	p.outbound = nil
}

func (p *dummyPeer) Status() raft.Status {
	return raft.Status{
		ID:      p.id,
		Role:    raft.RoleFollower,
		Term:    1,
		Commit:  p.pongs,
		Applied: p.lastIndex,
	}
}

func runDummyScenario(t *testing.T, seed int64) (*Cluster, []TraceEvent) {
	t.Helper()
	ids := []raft.NodeID{1, 2, 3}
	c := NewCluster(ClusterConfig{
		Seed:         seed,
		TickInterval: 50 * time.Millisecond,
		Network: NetworkConfig{
			MinDelay: 10 * time.Millisecond,
			MaxDelay: 150 * time.Millisecond,
			DropRate: 0.15,
			DupRate:  0.10,
		},
	})
	factory := newDummyPeerFactory(ids)
	for _, id := range ids {
		c.AddNode(id, raft.NewMemoryStorage(), factory)
	}

	if err := c.RunTicks(50); err != nil {
		t.Fatalf("RunTicks(0..50) error = %v", err)
	}
	c.Net().Partition([]raft.NodeID{1}, []raft.NodeID{2, 3})
	if err := c.RunTicks(50); err != nil {
		t.Fatalf("RunTicks(50..100) error = %v", err)
	}
	c.Net().Heal()
	if err := c.RunTicks(20); err != nil {
		t.Fatalf("RunTicks(100..120) error = %v", err)
	}
	c.Crash(2)
	if err := c.RunTicks(30); err != nil {
		t.Fatalf("RunTicks(120..150) error = %v", err)
	}
	c.Restart(2)
	if err := c.RunTicks(50); err != nil {
		t.Fatalf("RunTicks(150..200) error = %v", err)
	}

	return c, c.Trace()
}

func TestDummyNodesDeterministicReproducibility(t *testing.T) {
	c1, trace1 := runDummyScenario(t, 42)
	c2, trace2 := runDummyScenario(t, 42)

	if len(trace1) == 0 {
		t.Fatal("expected non-empty trace")
	}
	if !reflect.DeepEqual(trace1, trace2) {
		t.Fatalf("traces differ for identical seed 42 (len1=%d len2=%d)", len(trace1), len(trace2))
	}
	if c1.Net().Stats() != c2.Net().Stats() {
		t.Fatalf("net stats differ: %+v vs %+v", c1.Net().Stats(), c2.Net().Stats())
	}

	stats := c1.Net().Stats()
	if stats.Sent == 0 || stats.Delivered == 0 || stats.Dropped == 0 || stats.Duplicated == 0 || stats.Blocked == 0 {
		t.Fatalf("expected all network fault counters > 0, got %+v", stats)
	}

	for _, id := range c1.NodeIDs() {
		if c1.Node(id).Status() != c2.Node(id).Status() {
			t.Fatalf("node %d status differs: %+v vs %+v", id, c1.Node(id).Status(), c2.Node(id).Status())
		}
		hs1, ent1, _, _ := c1.Storage(id).Load()
		hs2, ent2, _, _ := c2.Storage(id).Load()
		if !hs1.Equal(hs2) || !reflect.DeepEqual(ent1, ent2) {
			t.Fatalf("node %d storage differs across identical seed runs", id)
		}
	}

	_, traceOther := runDummyScenario(t, 43)
	if reflect.DeepEqual(trace1, traceOther) {
		t.Fatal("expected different seeds (42 vs 43) to produce different traces")
	}
}

func TestSimNetPartitionDropDupAndOrder(t *testing.T) {
	clock := NewSimClock()
	// Zero drop/dup with fixed delay preserves send order via monotonic seq.
	net := NewSimNet(NetworkConfig{MinDelay: 20 * time.Millisecond, MaxDelay: 20 * time.Millisecond}, clock, nil)

	// Unidirectional block: 1->2 blocked, 2->1 allowed.
	net.BlockLink(1, 2)
	net.Send(raft.Message{From: 1, To: 2, Index: 1})
	net.Send(raft.Message{From: 2, To: 1, Index: 2})
	net.Send(raft.Message{From: 2, To: 1, Index: 3})

	clock.Advance(20 * time.Millisecond)
	due := net.DeliverDue(clock.Now())
	if len(due) != 2 || due[0].Index != 2 || due[1].Index != 3 {
		t.Fatalf("DeliverDue = %+v, want indexes [2, 3]", due)
	}
	if st := net.Stats(); st.Blocked != 1 || st.Delivered != 2 {
		t.Fatalf("unexpected stats: %+v", st)
	}

	// Unblock and isolate node 1.
	net.UnblockLink(1, 2)
	net.Isolate(1, []raft.NodeID{1, 2, 3})
	if !net.IsBlocked(1, 2) || !net.IsBlocked(2, 1) || !net.IsBlocked(1, 3) {
		t.Fatal("expected node 1 to be fully isolated")
	}
	net.Reconnect(1, []raft.NodeID{1, 2, 3})
	if net.IsBlocked(1, 2) || net.IsBlocked(2, 1) || net.IsBlocked(1, 3) {
		t.Fatal("expected node 1 to be reconnected")
	}

	// 100% drop rate drops all messages.
	dropNet := NewSimNet(NetworkConfig{DropRate: 1.0}, clock, NewCluster(ClusterConfig{Seed: 1}).rng)
	dropNet.Send(raft.Message{From: 1, To: 2})
	if dropNet.Pending() != 0 || dropNet.Stats().Dropped != 1 {
		t.Fatalf("expected 100%% drop rate to drop message, pending=%d stats=%+v", dropNet.Pending(), dropNet.Stats())
	}

	// 100% dup rate duplicates every non-dropped message.
	dupNet := NewSimNet(NetworkConfig{DupRate: 1.0}, clock, NewCluster(ClusterConfig{Seed: 1}).rng)
	dupNet.Send(raft.Message{From: 1, To: 2, Context: []byte("dup")})
	if dupNet.Pending() != 2 || dupNet.Stats().Duplicated != 1 {
		t.Fatalf("expected 100%% dup rate to enqueue 2 copies, pending=%d stats=%+v", dupNet.Pending(), dupNet.Stats())
	}
}

func TestClusterInvariantInjectAndDuration(t *testing.T) {
	ids := []raft.NodeID{1, 2}
	c := NewCluster(ClusterConfig{Seed: 7, TickInterval: 100 * time.Millisecond})
	factory := newDummyPeerFactory(ids)
	for _, id := range ids {
		c.AddNode(id, raft.NewMemoryStorage(), factory)
	}

	// Inject a direct ping to node 2 and advance 100ms for pong delivery.
	if err := c.InjectMessage(raft.Message{
		Type:    raft.MsgCustom,
		From:    1,
		To:      2,
		Term:    1,
		Index:   99,
		Context: []byte("ping"),
	}); err != nil {
		t.Fatalf("InjectMessage() error = %v", err)
	}
	if err := c.RunDuration(150 * time.Millisecond); err != nil {
		t.Fatalf("RunDuration() error = %v", err)
	}
	if c.Node(1).Status().Commit < 1 {
		t.Fatalf("expected node 1 to receive pong after RunDuration, status=%+v", c.Node(1).Status())
	}

	sentinelErr := errors.New("invariant violated")
	c.AddInvariant(func(cl *Cluster) error {
		return sentinelErr
	})
	if err := c.RunTicks(5); !errors.Is(err, sentinelErr) {
		t.Fatalf("RunTicks() error = %v, want %v", err, sentinelErr)
	}
}

func TestSimClockPanicsOnNegativeOrBackwards(t *testing.T) {
	clk := NewSimClock()
	start := clk.Now()
	clk.Advance(10 * time.Millisecond)
	if !clk.Now().Equal(start.Add(10 * time.Millisecond)) {
		t.Fatalf("unexpected clock time: %v", clk.Now())
	}
	clk.AdvanceTo(start.Add(25 * time.Millisecond))

	assertPanics := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Fatalf("%s did not panic", name)
			}
		}()
		fn()
	}
	assertPanics("Advance(-1)", func() { clk.Advance(-time.Millisecond) })
	assertPanics("AdvanceTo(past)", func() { clk.AdvanceTo(start) })
}
