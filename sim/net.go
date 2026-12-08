package sim

import (
	"container/heap"
	"math/rand/v2"
	"time"

	"kvraft/internal/raft"
)

// NetworkConfig configures latency, packet loss, and duplication for SimNet.
type NetworkConfig struct {
	MinDelay time.Duration
	MaxDelay time.Duration
	DropRate float64
	DupRate  float64
}

// NetStats records cumulative message delivery counters observed by SimNet.
type NetStats struct {
	Sent       uint64
	Delivered  uint64
	Dropped    uint64
	Duplicated uint64
	Blocked    uint64
}

type linkKey struct {
	from raft.NodeID
	to   raft.NodeID
}

type scheduledMsg struct {
	deliverAt time.Time
	seq       uint64
	msg       raft.Message
}

type msgHeap []scheduledMsg

func (h msgHeap) Len() int { return len(h) }

func (h msgHeap) Less(i, j int) bool {
	if !h[i].deliverAt.Equal(h[j].deliverAt) {
		return h[i].deliverAt.Before(h[j].deliverAt)
	}
	return h[i].seq < h[j].seq
}

func (h msgHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *msgHeap) Push(x any) {
	*h = append(*h, x.(scheduledMsg))
}

func (h *msgHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// SimNet simulates an unreliable, delayed, reordering, and partitionable network deterministically.
type SimNet struct {
	cfg     NetworkConfig
	clock   *SimClock
	rng     *rand.Rand
	queue   msgHeap
	nextSeq uint64
	blocked map[linkKey]bool
	stats   NetStats
}

// NewSimNet constructs a deterministic simulated network driven by clock and rng.
func NewSimNet(cfg NetworkConfig, clock *SimClock, rng *rand.Rand) *SimNet {
	if cfg.MinDelay < 0 {
		cfg.MinDelay = 0
	}
	if cfg.MaxDelay < cfg.MinDelay {
		cfg.MaxDelay = cfg.MinDelay
	}
	return &SimNet{
		cfg:     cfg,
		clock:   clock,
		rng:     rng,
		blocked: make(map[linkKey]bool),
	}
}

// Send enqueues msg for future delivery according to partitions, drop/dup rates, and delay bounds.
func (n *SimNet) Send(msg raft.Message) {
	n.stats.Sent++

	if n.blocked[linkKey{from: msg.From, to: msg.To}] {
		n.stats.Blocked++
		return
	}

	if n.cfg.DropRate > 0 && n.rng.Float64() < n.cfg.DropRate {
		n.stats.Dropped++
		return
	}

	n.schedule(msg.Clone())

	if n.cfg.DupRate > 0 && n.rng.Float64() < n.cfg.DupRate {
		n.stats.Duplicated++
		n.schedule(msg.Clone())
	}
}

func (n *SimNet) schedule(msg raft.Message) {
	delay := n.randomDelay()
	n.nextSeq++
	heap.Push(&n.queue, scheduledMsg{
		deliverAt: n.clock.Now().Add(delay),
		seq:       n.nextSeq,
		msg:       msg,
	})
}

func (n *SimNet) randomDelay() time.Duration {
	if n.cfg.MaxDelay == n.cfg.MinDelay {
		return n.cfg.MinDelay
	}
	span := int64(n.cfg.MaxDelay - n.cfg.MinDelay)
	return n.cfg.MinDelay + time.Duration(n.rng.Int64N(span+1))
}

// DeliverDue pops and returns all messages whose delivery time is <= now in deterministic order.
func (n *SimNet) DeliverDue(now time.Time) []raft.Message {
	var due []raft.Message
	for len(n.queue) > 0 && !n.queue[0].deliverAt.After(now) {
		item := heap.Pop(&n.queue).(scheduledMsg)
		n.stats.Delivered++
		due = append(due, item.msg)
	}
	return due
}

// Pending returns the number of messages currently queued in transit.
func (n *SimNet) Pending() int {
	return len(n.queue)
}

// Stats returns a copy of the network delivery statistics.
func (n *SimNet) Stats() NetStats {
	return n.stats
}

// BlockLink drops future messages sent from -> to.
func (n *SimNet) BlockLink(from, to raft.NodeID) {
	n.blocked[linkKey{from: from, to: to}] = true
}

// UnblockLink restores the directed link from -> to.
func (n *SimNet) UnblockLink(from, to raft.NodeID) {
	delete(n.blocked, linkKey{from: from, to: to})
}

// IsBlocked reports whether the directed link from -> to is currently blocked.
func (n *SimNet) IsBlocked(from, to raft.NodeID) bool {
	return n.blocked[linkKey{from: from, to: to}]
}

// Partition blocks all bidirectional traffic between groupA and groupB.
func (n *SimNet) Partition(groupA, groupB []raft.NodeID) {
	for _, a := range groupA {
		for _, b := range groupB {
			if a == b {
				continue
			}
			n.BlockLink(a, b)
			n.BlockLink(b, a)
		}
	}
}

// Isolate blocks all bidirectional traffic between id and every other node in allIDs.
func (n *SimNet) Isolate(id raft.NodeID, allIDs []raft.NodeID) {
	for _, other := range allIDs {
		if other == id {
			continue
		}
		n.BlockLink(id, other)
		n.BlockLink(other, id)
	}
}

// Reconnect unblocks all bidirectional traffic between id and every other node in allIDs.
func (n *SimNet) Reconnect(id raft.NodeID, allIDs []raft.NodeID) {
	for _, other := range allIDs {
		if other == id {
			continue
		}
		n.UnblockLink(id, other)
		n.UnblockLink(other, id)
	}
}

// Heal removes all link blocks and restores full connectivity.
func (n *SimNet) Heal() {
	clear(n.blocked)
}
