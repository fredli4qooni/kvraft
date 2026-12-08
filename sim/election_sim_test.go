package sim

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"

	"kvraft/internal/raft"
)

func newRaftCluster(
	seed int64,
	n int,
	netCfg NetworkConfig,
	disableTrace bool,
	preVote bool,
	checkQuorum bool,
) (*Cluster, *ElectionSafetyChecker) {
	c := NewCluster(ClusterConfig{
		Seed:         seed,
		TickInterval: 50 * time.Millisecond,
		Network:      netCfg,
		DisableTrace: disableTrace,
	})
	checker := NewElectionSafetyChecker()
	c.AddInvariant(checker.Check)

	peers := make([]raft.NodeID, n)
	for i := 0; i < n; i++ {
		peers[i] = raft.NodeID(i + 1)
	}

	factory := func(id raft.NodeID, storage raft.Storage, rng raft.Rand) raft.Peer {
		r, err := raft.NewRaft(raft.Config{
			ID:            id,
			Peers:         peers,
			ElectionTick:  10, // 500ms-1000ms at 50ms tick
			HeartbeatTick: 2,  // 100ms
			PreVote:       preVote,
			CheckQuorum:   checkQuorum,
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

func findLeaders(c *Cluster) []raft.Status {
	var leaders []raft.Status
	for _, id := range c.NodeIDs() {
		if c.IsCrashed(id) {
			continue
		}
		st := c.Node(id).Status()
		if st.Role == raft.RoleLeader {
			leaders = append(leaders, st)
		}
	}
	return leaders
}

func waitForSingleLeader(t *testing.T, c *Cluster, maxTicks int) raft.Status {
	t.Helper()
	for i := 0; i < maxTicks; i++ {
		if err := c.Tick(); err != nil {
			t.Fatalf("Tick() error = %v", err)
		}
		if leaders := findLeaders(c); len(leaders) == 1 {
			return leaders[0]
		}
	}
	t.Fatalf("no single leader elected within %d ticks; statuses=%v", maxTicks, allStatuses(c))
	return raft.Status{}
}

func allStatuses(c *Cluster) []raft.Status {
	var out []raft.Status
	for _, id := range c.NodeIDs() {
		if !c.IsCrashed(id) {
			out = append(out, c.Node(id).Status())
		}
	}
	return out
}

func TestElectionNormal3And5Nodes(t *testing.T) {
	for _, n := range []int{3, 5} {
		c, _ := newRaftCluster(100+int64(n), n, NetworkConfig{
			MinDelay: 5 * time.Millisecond,
			MaxDelay: 25 * time.Millisecond,
		}, false, true, true)

		// Must elect a leader within < 2s virtual time (40 ticks at 50ms).
		leader := waitForSingleLeader(t, c, 40)

		// Leader remains stable for another 40 ticks.
		if err := c.RunTicks(40); err != nil {
			t.Fatalf("RunTicks() error = %v", err)
		}
		leaders := findLeaders(c)
		if len(leaders) != 1 || leaders[0].ID != leader.ID || leaders[0].Term != leader.Term {
			t.Fatalf("%d-node cluster unstable: got leaders %+v, want %+v", n, leaders, leader)
		}
	}
}

func TestElectionLeaderFailover(t *testing.T) {
	c, _ := newRaftCluster(202, 5, NetworkConfig{
		MinDelay: 5 * time.Millisecond,
		MaxDelay: 20 * time.Millisecond,
	}, false, true, true)

	l1 := waitForSingleLeader(t, c, 40)
	c.Crash(l1.ID)

	l2 := waitForSingleLeader(t, c, 40)
	if l2.ID == l1.ID || l2.Term <= l1.Term {
		t.Fatalf("expected new leader in higher term after crash: l1=%+v l2=%+v", l1, l2)
	}

	c.Crash(l2.ID)
	l3 := waitForSingleLeader(t, c, 40)
	if l3.ID == l1.ID || l3.ID == l2.ID || l3.Term <= l2.Term {
		t.Fatalf("expected third leader in higher term after second crash: l2=%+v l3=%+v", l2, l3)
	}
}

func TestElectionPartitionMinorityAndMajority(t *testing.T) {
	// 3-node cluster: isolate leader (1 node) vs majority (2 nodes).
	c3, _ := newRaftCluster(301, 3, NetworkConfig{
		MinDelay: 5 * time.Millisecond,
		MaxDelay: 15 * time.Millisecond,
	}, false, true, true)
	oldLeader := waitForSingleLeader(t, c3, 40)

	c3.Net().Isolate(oldLeader.ID, c3.NodeIDs())
	if err := c3.RunTicks(40); err != nil {
		t.Fatalf("RunTicks(partition 3-node) error = %v", err)
	}
	if st := c3.Node(oldLeader.ID).Status(); st.Role == raft.RoleLeader {
		t.Fatalf("isolated 3-node leader %d did not step down: %+v", oldLeader.ID, st)
	}
	leaders := findLeaders(c3)
	if len(leaders) != 1 || leaders[0].ID == oldLeader.ID || leaders[0].Term <= oldLeader.Term {
		t.Fatalf("expected new leader on majority side, got %+v (old=%+v)", leaders, oldLeader)
	}

	c3.Net().Heal()
	if err := c3.RunTicks(30); err != nil {
		t.Fatalf("RunTicks(heal 3-node) error = %v", err)
	}
	if len(findLeaders(c3)) != 1 {
		t.Fatalf("expected 1 leader after heal, got %+v", allStatuses(c3))
	}

	// 5-node cluster: partition 2 nodes (including leader) vs 3 nodes.
	c5, _ := newRaftCluster(305, 5, NetworkConfig{
		MinDelay: 5 * time.Millisecond,
		MaxDelay: 15 * time.Millisecond,
	}, false, true, true)
	l5 := waitForSingleLeader(t, c5, 40)

	var minority, majority []raft.NodeID
	minority = append(minority, l5.ID)
	for _, id := range c5.NodeIDs() {
		if id == l5.ID {
			continue
		}
		if len(minority) < 2 {
			minority = append(minority, id)
		} else {
			majority = append(majority, id)
		}
	}

	c5.Net().Partition(minority, majority)
	if err := c5.RunTicks(50); err != nil {
		t.Fatalf("RunTicks(partition 5-node) error = %v", err)
	}
	for _, id := range minority {
		if st := c5.Node(id).Status(); st.Role == raft.RoleLeader {
			t.Fatalf("minority node %d still claims leader: %+v", id, st)
		}
	}
	leaders5 := findLeaders(c5)
	if len(leaders5) != 1 || leaders5[0].Term <= l5.Term {
		t.Fatalf("expected 1 new leader in majority of 5-node cluster, got %+v", leaders5)
	}

	c5.Net().Heal()
	if err := c5.RunTicks(30); err != nil {
		t.Fatalf("RunTicks(heal 5-node) error = %v", err)
	}
	if len(findLeaders(c5)) != 1 {
		t.Fatalf("expected 1 leader in 5-node cluster after heal, got %+v", allStatuses(c5))
	}
}

func TestElectionPreVoteNoDisruptionOnHeal(t *testing.T) {
	c, _ := newRaftCluster(404, 3, NetworkConfig{
		MinDelay: 5 * time.Millisecond,
		MaxDelay: 15 * time.Millisecond,
	}, false, true, true)
	leader := waitForSingleLeader(t, c, 40)

	var isolated raft.NodeID
	for _, id := range c.NodeIDs() {
		if id != leader.ID {
			isolated = id
			break
		}
	}

	c.Net().Isolate(isolated, c.NodeIDs())
	if err := c.RunTicks(100); err != nil {
		t.Fatalf("RunTicks(isolated) error = %v", err)
	}
	if st := c.Node(isolated).Status(); st.Term != leader.Term {
		t.Fatalf("isolated follower bumped term with PreVote enabled: got %d, want %d", st.Term, leader.Term)
	}

	c.Net().Heal()
	if err := c.RunTicks(40); err != nil {
		t.Fatalf("RunTicks(healed) error = %v", err)
	}
	leaders := findLeaders(c)
	if len(leaders) != 1 || leaders[0].ID != leader.ID || leaders[0].Term != leader.Term {
		t.Fatalf("PreVote failed to prevent disruption on heal: got %+v, want %+v", leaders, leader)
	}
}

func TestElectionDeterministicReproducibility(t *testing.T) {
	run := func() ([]TraceEvent, []raft.Status, map[uint64]raft.NodeID) {
		c, checker := newRaftCluster(1337, 5, NetworkConfig{
			MinDelay: 10 * time.Millisecond,
			MaxDelay: 120 * time.Millisecond,
			DropRate: 0.15,
			DupRate:  0.10,
		}, false, true, true)

		if err := c.RunTicks(35); err != nil {
			t.Fatalf("phase1 error = %v", err)
		}
		c.Net().Partition([]raft.NodeID{1, 2}, []raft.NodeID{3, 4, 5})
		if err := c.RunTicks(40); err != nil {
			t.Fatalf("phase2 error = %v", err)
		}
		c.Crash(3)
		if err := c.RunTicks(30); err != nil {
			t.Fatalf("phase3 error = %v", err)
		}
		c.Net().Heal()
		c.Restart(3)
		if err := c.RunTicks(50); err != nil {
			t.Fatalf("phase4 error = %v", err)
		}
		return c.Trace(), allStatuses(c), checker.LeadersByTerm()
	}

	t1, s1, l1 := run()
	t2, s2, l2 := run()

	if !reflect.DeepEqual(t1, t2) {
		t.Fatalf("simulation trace not reproducible for seed 1337")
	}
	if !reflect.DeepEqual(s1, s2) {
		t.Fatalf("node statuses differ across identical runs: %+v vs %+v", s1, s2)
	}
	if !reflect.DeepEqual(l1, l2) {
		t.Fatalf("leadersByTerm differ across identical runs: %+v vs %+v", l1, l2)
	}
}

func TestElectionSafety1000Seeds(t *testing.T) {
	const totalSeeds = 1024

	for seed := int64(1); seed <= totalSeeds; seed++ {
		n := 3
		if seed%2 == 0 {
			n = 5
		}

		rng := rand.New(rand.NewPCG(uint64(seed), uint64(seed)^0xa5a5a5a55a5a5a5a))
		minDelay := time.Duration(rng.IntN(30)) * time.Millisecond
		maxDelay := minDelay + time.Duration(30+rng.IntN(150))*time.Millisecond
		dropRate := float64(rng.IntN(26)) / 100.0 // 0.00 .. 0.25
		dupRate := float64(rng.IntN(16)) / 100.0  // 0.00 .. 0.15

		c, checker := newRaftCluster(seed, n, NetworkConfig{
			MinDelay: minDelay,
			MaxDelay: maxDelay,
			DropRate: dropRate,
			DupRate:  dupRate,
		}, true, true, true)

		ids := c.NodeIDs()
		// Run 3 chaotic fault phases.
		for phase := 0; phase < 3; phase++ {
			c.Net().Heal()
			for _, id := range ids {
				if c.IsCrashed(id) {
					c.Restart(id)
				}
			}

			// Random partition on ~50% of phases.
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

			// Random minority crash on ~50% of phases.
			if rng.IntN(2) == 0 {
				maxCrash := (n - 1) / 2
				crashCount := 1 + rng.IntN(maxCrash)
				for k := 0; k < crashCount; k++ {
					c.Crash(ids[rng.IntN(n)])
				}
			}

			ticks := 25 + rng.IntN(35)
			if err := c.RunTicks(ticks); err != nil {
				t.Fatalf("seed %d phase %d failed: %v", seed, phase, err)
			}
		}

		// Heal and restart all nodes, then verify convergence to a single stable leader.
		c.Net().Heal()
		for _, id := range ids {
			if c.IsCrashed(id) {
				c.Restart(id)
			}
		}

		converged := false
		for i := 0; i < 120; i++ {
			if err := c.Tick(); err != nil {
				t.Fatalf("seed %d stabilization tick %d failed: %v", seed, i, err)
			}
			if i >= 40 && len(findLeaders(c)) == 1 {
				converged = true
				break
			}
		}
		if !converged {
			t.Fatalf("seed %d (n=%d, drop=%.2f) did not converge to 1 leader; statuses=%+v",
				seed, n, dropRate, allStatuses(c))
		}
		if len(checker.LeadersByTerm()) == 0 {
			t.Fatalf("seed %d never elected any leader", seed)
		}
	}
}
