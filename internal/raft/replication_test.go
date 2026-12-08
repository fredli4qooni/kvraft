package raft

import (
	"errors"
	"reflect"
	"testing"
)

func TestLeaderAppendsNoOpOnElection(t *testing.T) {
	st := NewMemoryStorage()
	r := mustNewRaft(t, Config{
		ID:            1,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  10,
		HeartbeatTick: 2,
		PreVote:       false,
		CheckQuorum:   true,
		Storage:       st,
		Rand:          newTestRand(11),
	})

	_ = r.Step(Message{Type: MsgHup})
	drainReadyMsgs(t, r, st)
	_ = r.Step(Message{Type: MsgRequestVoteResp, From: 2, To: 1, Term: 1, Reject: false})

	rd := r.Ready()
	if len(rd.Entries) != 1 || rd.Entries[0].Type != EntryNoOp || rd.Entries[0].Index != 1 || rd.Entries[0].Term != 1 {
		t.Fatalf("expected leader no-op entry (Index=1, Term=1), got %+v", rd.Entries)
	}
	if len(rd.Messages) != 2 {
		t.Fatalf("expected 2 MsgAppend messages, got %+v", rd.Messages)
	}
	for _, m := range rd.Messages {
		if m.Type != MsgAppend || len(m.Entries) != 1 || m.Entries[0].Type != EntryNoOp {
			t.Fatalf("expected MsgAppend carrying no-op, got %+v", m)
		}
	}
	if err := st.Save(rd.HardState, rd.Entries); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	r.Advance(rd)
}

func TestFigure8CommitRule(t *testing.T) {
	// Prepopulate storage with [1(t1), 2(t2)] at term 3 (uncommitted).
	st := NewMemoryStorage()
	if err := st.Save(HardState{Term: 3, Vote: 1}, []Entry{
		{Term: 1, Index: 1, Type: EntryNormal, Data: []byte("old-1")},
		{Term: 2, Index: 2, Type: EntryNormal, Data: []byte("old-2")},
	}); err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	r := mustNewRaft(t, Config{
		ID:            1,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  10,
		HeartbeatTick: 2,
		PreVote:       false,
		Storage:       st,
		Rand:          newTestRand(12),
	})

	// Node 1 wins election in term 4, appending no-op at index 3 (term 4).
	_ = r.Step(Message{Type: MsgHup})
	drainReadyMsgs(t, r, st)
	_ = r.Step(Message{Type: MsgRequestVoteResp, From: 2, To: 1, Term: 4, Reject: false})
	drainReadyMsgs(t, r, st)

	if r.Status().Role != RoleLeader || r.Status().Term != 4 {
		t.Fatalf("expected Leader at term 4, got %+v", r.Status())
	}

	// Both followers report matching up to index 2 (from old term 2).
	// Even though index 2 is now on 3/3 nodes, leader MUST NOT commit index 2 directly.
	_ = r.Step(Message{Type: MsgAppendResp, From: 2, To: 1, Term: 4, Index: 2, Reject: false})
	_ = r.Step(Message{Type: MsgAppendResp, From: 3, To: 1, Term: 4, Index: 2, Reject: false})
	if r.Status().Commit != 0 {
		t.Fatalf("Figure 8 violation: committed old-term index %d before current-term entry", r.Status().Commit)
	}

	// Once follower 2 acknowledges index 3 (current term 4), commit jumps to 3,
	// indirectly committing entries 1, 2, and 3.
	_ = r.Step(Message{Type: MsgAppendResp, From: 2, To: 1, Term: 4, Index: 3, Reject: false})
	if r.Status().Commit != 3 {
		t.Fatalf("expected Commit to jump to 3, got %d", r.Status().Commit)
	}
}

func TestFastBacktracking(t *testing.T) {
	// Leader 1 has [1(t1), 2(t5), 3(t5)].
	lSt := NewMemoryStorage()
	if err := lSt.Save(HardState{Term: 4, Vote: 1}, []Entry{
		{Term: 1, Index: 1, Type: EntryNormal, Data: []byte("shared")},
	}); err != nil {
		t.Fatalf("lSt.Save() error = %v", err)
	}
	leader := mustNewRaft(t, Config{
		ID:            1,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  10,
		HeartbeatTick: 2,
		PreVote:       false,
		Storage:       lSt,
		Rand:          newTestRand(13),
	})
	_ = leader.Step(Message{Type: MsgHup})
	drainReadyMsgs(t, leader, lSt)
	_ = leader.Step(Message{Type: MsgRequestVoteResp, From: 2, To: 1, Term: 5, Reject: false})
	msgs := drainReadyMsgs(t, leader, lSt)
	_ = leader.Step(Message{Type: MsgPropose, Entries: []Entry{{Type: EntryNormal, Data: []byte("new-cmd")}}})
	msgs = append(msgs, drainReadyMsgs(t, leader, lSt)...)

	// Follower 2 has 21 entries spanning 4 stale terms (t1, t2, t3, t4).
	fSt := NewMemoryStorage()
	var stale []Entry
	stale = append(stale, Entry{Term: 1, Index: 1, Type: EntryNormal, Data: []byte("shared")})
	for idx := uint64(2); idx <= 21; idx++ {
		term := uint64(1 + (idx-2)/5) // terms 1, 2, 3, 4
		stale = append(stale, Entry{Term: term, Index: idx, Type: EntryNormal, Data: []byte("stale")})
	}
	if err := fSt.Save(HardState{Term: 4}, stale); err != nil {
		t.Fatalf("fSt.Save() error = %v", err)
	}
	follower := mustNewRaft(t, Config{
		ID:            2,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  10,
		HeartbeatTick: 2,
		PreVote:       false,
		Storage:       fSt,
		Rand:          newTestRand(14),
	})

	// Run synchronous RPC exchange between leader and follower, counting round trips.
	roundTrips := 0
	for len(msgs) > 0 && roundTrips < 10 {
		var toFollower []Message
		for _, m := range msgs {
			if m.To == 2 {
				toFollower = append(toFollower, m.Clone())
			}
		}
		msgs = nil
		if len(toFollower) == 0 {
			break
		}
		roundTrips++

		var replies []Message
		for _, m := range toFollower {
			if err := follower.Step(m); err != nil {
				t.Fatalf("follower.Step() error = %v", err)
			}
			replies = append(replies, drainReadyMsgs(t, follower, fSt)...)
		}

		for _, rMsg := range replies {
			if rMsg.To == 1 {
				if err := leader.Step(rMsg.Clone()); err != nil {
					t.Fatalf("leader.Step() error = %v", err)
				}
				msgs = append(msgs, drainReadyMsgs(t, leader, lSt)...)
			}
		}
	}

	if roundTrips > 5 {
		t.Fatalf("fast backtracking took %d round trips, expected <= 5", roundTrips)
	}

	_, lEnts, _, _ := lSt.Load()
	_, fEnts, _, _ := fSt.Load()
	if !reflect.DeepEqual(lEnts, fEnts) {
		t.Fatalf("follower log did not converge to leader log:\nleader=%+v\nfollower=%+v", lEnts, fEnts)
	}
}

func TestDelayedDuplicateAppendDoesNotTruncate(t *testing.T) {
	st := NewMemoryStorage()
	if err := st.Save(HardState{Term: 1}, []Entry{
		{Term: 1, Index: 1, Type: EntryNormal, Data: []byte("1")},
		{Term: 1, Index: 2, Type: EntryNormal, Data: []byte("2")},
		{Term: 1, Index: 3, Type: EntryNormal, Data: []byte("3")},
	}); err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	r := mustNewRaft(t, Config{
		ID:            2,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  10,
		HeartbeatTick: 2,
		Storage:       st,
		Rand:          newTestRand(15),
	})

	// Delayed MsgAppend carrying only prefix entry 2 must NOT truncate entry 3.
	err := r.Step(Message{
		Type:    MsgAppend,
		From:    1,
		To:      2,
		Term:    1,
		Index:   1,
		LogTerm: 1,
		Entries: []Entry{{Term: 1, Index: 2, Type: EntryNormal, Data: []byte("2")}},
		Commit:  2,
	})
	if err != nil {
		t.Fatalf("Step(MsgAppend) error = %v", err)
	}
	msgs := drainReadyMsgs(t, r, st)
	if len(msgs) != 1 || msgs[0].Reject || msgs[0].Index != 2 {
		t.Fatalf("unexpected MsgAppendResp: %+v", msgs)
	}

	lastIdx, _ := st.LastIndex()
	if lastIdx != 3 {
		t.Fatalf("delayed MsgAppend truncated log: LastIndex = %d, want 3", lastIdx)
	}
}

func TestNonLeaderRejectsPropose(t *testing.T) {
	st := NewMemoryStorage()
	r := mustNewRaft(t, Config{
		ID:            1,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  10,
		HeartbeatTick: 2,
		PreVote:       false,
		Storage:       st,
		Rand:          newTestRand(16),
	})

	err := r.Step(Message{Type: MsgPropose, Entries: []Entry{{Data: []byte("x")}}})
	if !errors.Is(err, ErrNotLeader) {
		t.Fatalf("Follower Step(MsgPropose) error = %v, want ErrNotLeader", err)
	}

	_ = r.Step(Message{Type: MsgHup})
	drainReadyMsgs(t, r, st)
	err = r.Step(Message{Type: MsgPropose, Entries: []Entry{{Data: []byte("x")}}})
	if !errors.Is(err, ErrNotLeader) {
		t.Fatalf("Candidate Step(MsgPropose) error = %v, want ErrNotLeader", err)
	}
}

func TestApplyLoopAndRestartReplay(t *testing.T) {
	st := NewMemoryStorage()
	cfg := Config{
		ID:            1,
		Peers:         []NodeID{1},
		ElectionTick:  10,
		HeartbeatTick: 2,
		PreVote:       false,
		Storage:       st,
		Rand:          newTestRand(17),
	}
	r := mustNewRaft(t, cfg)

	_ = r.Step(Message{Type: MsgHup})
	_ = r.Step(Message{Type: MsgPropose, Entries: []Entry{{Type: EntryNormal, Data: []byte("a")}}})
	_ = r.Step(Message{Type: MsgPropose, Entries: []Entry{{Type: EntryNormal, Data: []byte("b")}}})

	rd := r.Ready()
	if len(rd.CommittedEntries) != 3 {
		t.Fatalf("expected 3 CommittedEntries (noop + a + b), got %d", len(rd.CommittedEntries))
	}
	if err := st.Save(rd.HardState, rd.Entries); err != nil {
		t.Fatalf("Save() error = %v", err)
	}
	r.Advance(rd)

	if r.HasReady() {
		t.Fatal("expected HasReady() == false after Advance")
	}

	// Recreate node from persisted storage -> CommittedEntries (0, 3] replay cleanly.
	cfg.Rand = newTestRand(18)
	restarted := mustNewRaft(t, cfg)
	if !restarted.HasReady() {
		t.Fatal("expected restarted node to have CommittedEntries ready for replay")
	}
	rd2 := restarted.Ready()
	if len(rd2.CommittedEntries) != 3 || string(rd2.CommittedEntries[2].Data) != "b" {
		t.Fatalf("unexpected replayed CommittedEntries: %+v", rd2.CommittedEntries)
	}
	restarted.Advance(rd2)
	if restarted.HasReady() {
		t.Fatal("expected HasReady() == false after replay Advance")
	}
}
