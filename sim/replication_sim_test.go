package sim

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"

	"kvraft/internal/raft"
)

func newReplicationCluster(
	seed int64,
	n int,
	netCfg NetworkConfig,
	disableTrace bool,
) (*Cluster, *RaftInvariantChecker) {
	c := NewCluster(ClusterConfig{
		Seed:         seed,
		TickInterval: 50 * time.Millisecond,
		Network:      netCfg,
		DisableTrace: disableTrace,
	})
	checker := NewRaftInvariantChecker()
	c.AddInvariant(checker.Check)

	peers := make([]raft.NodeID, n)
	for i := 0; i < n; i++ {
		peers[i] = raft.NodeID(i + 1)
	}

	factory := func(id raft.NodeID, storage raft.Storage, rng raft.Rand) raft.Peer {
		r, err := raft.NewRaft(raft.Config{
			ID:            id,
			Peers:         peers,
			ElectionTick:  10,
			HeartbeatTick: 2,
			PreVote:       true,
			CheckQuorum:   true,
			Storage:       storage,
			Rand:          rng,
		})
		if err != nil {
			panic(fmt.Sprintf("NewRaft(%d) failed: %v", id, err))
		}
		return r
	}

	for _, id := range peers {
		c.AddNode(id, raft.NewMemoryStorage(), factory)
	}
	return c, checker
}

func assertClusterConverged(t *testing.T, c *Cluster) raft.Status {
	t.Helper()
	leaders := findLeaders(c)
	if len(leaders) != 1 {
		t.Fatalf("expected 1 leader after stabilization, got %+v (all=%+v)", leaders, allStatuses(c))
	}
	leader := leaders[0]

	_, leaderEnts, _, err := c.Storage(leader.ID).Load()
	if err != nil {
		t.Fatalf("leader Storage.Load() error = %v", err)
	}
	leaderApplied := c.AppliedEntries(leader.ID)
	if uint64(len(leaderApplied)) != leader.Commit {
		t.Fatalf("leader applied %d != commit %d", len(leaderApplied), leader.Commit)
	}

	for _, id := range c.NodeIDs() {
		if c.IsCrashed(id) {
			t.Fatalf("expected node %d to be running after stabilization", id)
		}
		_, ents, _, err := c.Storage(id).Load()
		if err != nil {
			t.Fatalf("node %d Storage.Load() error = %v", id, err)
		}
		if !reflect.DeepEqual(ents, leaderEnts) {
			t.Fatalf("node %d log diverged from leader %d:\nnode=%+v\nleader=%+v", id, leader.ID, ents, leaderEnts)
		}
		applied := c.AppliedEntries(id)
		if !reflect.DeepEqual(applied, leaderApplied) {
			t.Fatalf("node %d applied entries diverged from leader %d:\nnode=%+v\nleader=%+v", id, leader.ID, applied, leaderApplied)
		}
	}
	return leader
}

func TestReplicationBasic3And5Nodes(t *testing.T) {
	for _, n := range []int{3, 5} {
		c, _ := newReplicationCluster(500+int64(n), n, NetworkConfig{
			MinDelay: 5 * time.Millisecond,
			MaxDelay: 25 * time.Millisecond,
		}, false)

		leader := waitForSingleLeader(t, c, 40)

		const numProposals = 30
		for i := 0; i < numProposals; i++ {
			cmd := []byte(fmt.Sprintf("cmd-%02d", i))
			if err := c.Propose(leader.ID, cmd); err != nil {
				t.Fatalf("Propose(%d) error = %v", i, err)
			}
			if err := c.RunTicks(2); err != nil {
				t.Fatalf("RunTicks() error = %v", err)
			}
		}

		// Allow all followers to catch up and apply.
		if err := c.RunTicks(20); err != nil {
			t.Fatalf("RunTicks(catchup) error = %v", err)
		}

		finalLeader := assertClusterConverged(t, c)
		var normalCount int
		for _, e := range c.AppliedEntries(finalLeader.ID) {
			if e.Type == raft.EntryNormal {
				normalCount++
			}
		}
		if normalCount != numProposals {
			t.Fatalf("%d-node cluster applied %d normal proposals, want %d", n, normalCount, numProposals)
		}
	}
}

func TestReplicationPartitionAndLogDivergence(t *testing.T) {
	c, _ := newReplicationCluster(601, 3, NetworkConfig{
		MinDelay: 5 * time.Millisecond,
		MaxDelay: 15 * time.Millisecond,
	}, false)

	oldLeader := waitForSingleLeader(t, c, 40)
	if err := c.Propose(oldLeader.ID, []byte("initial-committed")); err != nil {
		t.Fatalf("Propose(initial) error = %v", err)
	}
	if err := c.RunTicks(10); err != nil {
		t.Fatalf("RunTicks(initial) error = %v", err)
	}

	// Isolate oldLeader before CheckQuorum steps it down, and propose uncommitted entries to it.
	c.Net().Isolate(oldLeader.ID, c.NodeIDs())
	for i := 0; i < 5; i++ {
		if err := c.Propose(oldLeader.ID, []byte(fmt.Sprintf("stale-uncommitted-%d", i))); err != nil {
			t.Fatalf("Propose(stale %d) error = %v", i, err)
		}
	}

	// Run until oldLeader steps down and majority elects a new leader.
	if err := c.RunTicks(45); err != nil {
		t.Fatalf("RunTicks(partition) error = %v", err)
	}
	leaders := findLeaders(c)
	if len(leaders) != 1 || leaders[0].ID == oldLeader.ID {
		t.Fatalf("expected new leader on majority side, got %+v", leaders)
	}
	newLeader := leaders[0]

	// Majority commits 5 different entries.
	for i := 0; i < 5; i++ {
		if err := c.Propose(newLeader.ID, []byte(fmt.Sprintf("majority-committed-%d", i))); err != nil {
			t.Fatalf("Propose(majority %d) error = %v", i, err)
		}
		if err := c.RunTicks(3); err != nil {
			t.Fatalf("RunTicks(majority %d) error = %v", i, err)
		}
	}

	// Heal partition and let isolated node truncate divergent suffix and catch up.
	c.Net().Heal()
	if err := c.RunTicks(40); err != nil {
		t.Fatalf("RunTicks(heal) error = %v", err)
	}

	finalLeader := assertClusterConverged(t, c)
	for _, e := range c.AppliedEntries(finalLeader.ID) {
		if len(e.Data) >= 5 && string(e.Data[:5]) == "stale" {
			t.Fatalf("uncommitted stale entry %q survived healing", e.Data)
		}
	}
}

func TestReplicationChaosRandomized(t *testing.T) {
	const totalSeeds = 256

	for seed := int64(1); seed <= totalSeeds; seed++ {
		n := 3
		if seed%2 == 0 {
			n = 5
		}

		rng := rand.New(rand.NewPCG(uint64(seed), uint64(seed)^0x517cc1b727220a95))
		minDelay := time.Duration(rng.IntN(20)) * time.Millisecond
		maxDelay := minDelay + time.Duration(20+rng.IntN(100))*time.Millisecond
		dropRate := float64(rng.IntN(21)) / 100.0 // 0.00 .. 0.20
		dupRate := float64(rng.IntN(16)) / 100.0  // 0.00 .. 0.15

		c, _ := newReplicationCluster(seed, n, NetworkConfig{
			MinDelay: minDelay,
			MaxDelay: maxDelay,
			DropRate: dropRate,
			DupRate:  dupRate,
		}, true)

		ids := c.NodeIDs()
		var propSeq int
		observedCommitted := make(map[string]bool)

		recordApplied := func() {
			for _, id := range ids {
				if c.IsCrashed(id) {
					continue
				}
				for _, e := range c.AppliedEntries(id) {
					if e.Type == raft.EntryNormal {
						observedCommitted[string(e.Data)] = true
					}
				}
			}
		}

		for phase := 0; phase < 4; phase++ {
			c.Net().Heal()
			for _, id := range ids {
				if c.IsCrashed(id) {
					c.Restart(id)
				}
			}

			if rng.IntN(2) == 0 {
				split := 1 + rng.IntN(n-1)
				perm := make([]raft.NodeID, n)
				copy(perm, ids)
				for i := n - 1; i > 0; i-- {
					j := rng.IntN(i + 1)
					perm[i], perm[j] = perm[j], perm[i]
				}
				c.Net().Partition(perm[:split], perm[split:])
			}

			if rng.IntN(2) == 0 {
				maxCrash := (n - 1) / 2
				crashCount := 1 + rng.IntN(maxCrash)
				for k := 0; k < crashCount; k++ {
					c.Crash(ids[rng.IntN(n)])
				}
			}

			ticks := 25 + rng.IntN(25)
			for tk := 0; tk < ticks; tk++ {
				if tk%5 == 0 {
					if leaders := findLeaders(c); len(leaders) > 0 {
						target := leaders[rng.IntN(len(leaders))].ID
						propSeq++
						_ = c.Propose(target, []byte(fmt.Sprintf("s%d-p%d", seed, propSeq)))
					}
				}
				if err := c.Tick(); err != nil {
					t.Fatalf("seed %d phase %d tick %d invariant/step error: %v", seed, phase, tk, err)
				}
				recordApplied()
			}
		}

		// Heal and restart all nodes, then stabilize and commit a final barrier proposal.
		c.Net().Heal()
		for _, id := range ids {
			if c.IsCrashed(id) {
				c.Restart(id)
			}
		}

		var finalLeaderID raft.NodeID
		for i := 0; i < 120; i++ {
			if err := c.Tick(); err != nil {
				t.Fatalf("seed %d recovery tick %d error: %v", seed, i, err)
			}
			if i >= 40 {
				if leaders := findLeaders(c); len(leaders) == 1 {
					finalLeaderID = leaders[0].ID
					break
				}
			}
		}
		if finalLeaderID == raft.None {
			t.Fatalf("seed %d (n=%d) failed to elect single leader during recovery; statuses=%+v",
				seed, n, allStatuses(c))
		}

		propSeq++
		barrier := fmt.Sprintf("s%d-barrier-%d", seed, propSeq)
		if err := c.Propose(finalLeaderID, []byte(barrier)); err != nil {
			t.Fatalf("seed %d barrier Propose(%d) error = %v", seed, finalLeaderID, err)
		}
		observedCommitted[barrier] = true

		// Run enough ticks for all followers to truncate divergent logs, commit barrier, and apply.
		if err := c.RunTicks(60); err != nil {
			t.Fatalf("seed %d stabilization RunTicks error = %v", seed, err)
		}

		leader := assertClusterConverged(t, c)
		appliedSet := make(map[string]bool)
		for _, e := range c.AppliedEntries(leader.ID) {
			if e.Type == raft.EntryNormal {
				appliedSet[string(e.Data)] = true
			}
		}
		for cmd := range observedCommitted {
			if !appliedSet[cmd] {
				t.Fatalf("seed %d lost previously applied command %q after recovery", seed, cmd)
			}
		}
	}
}
