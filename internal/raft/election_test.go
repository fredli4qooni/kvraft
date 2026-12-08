package raft

import (
	"math/rand/v2"
	"testing"
)

func newTestRand(seed int64) Rand {
	return rand.New(rand.NewPCG(uint64(seed), uint64(seed)^0x9e3779b97f4a7c15))
}

func mustNewRaft(t *testing.T, cfg Config) *Raft {
	t.Helper()
	r, err := NewRaft(cfg)
	if err != nil {
		t.Fatalf("NewRaft() error = %v", err)
	}
	return r
}

func drainReadyMsgs(t *testing.T, r *Raft, storage Storage) []Message {
	t.Helper()
	if !r.HasReady() {
		return nil
	}
	rd := r.Ready()
	if !rd.HardState.IsEmpty() || len(rd.Entries) > 0 {
		if err := storage.Save(rd.HardState, rd.Entries); err != nil {
			t.Fatalf("storage.Save() error = %v", err)
		}
	}
	msgs := rd.Messages
	r.Advance(rd)
	return msgs
}

func TestConfigValidate(t *testing.T) {
	st := NewMemoryStorage()
	rng := newTestRand(1)

	cases := []struct {
		name string
		cfg  Config
	}{
		{"zero ID", Config{ID: None, Peers: []NodeID{1}, ElectionTick: 10, HeartbeatTick: 2, Storage: st, Rand: rng}},
		{"empty peers", Config{ID: 1, Peers: nil, ElectionTick: 10, HeartbeatTick: 2, Storage: st, Rand: rng}},
		{"peer None", Config{ID: 1, Peers: []NodeID{1, None}, ElectionTick: 10, HeartbeatTick: 2, Storage: st, Rand: rng}},
		{"self missing", Config{ID: 1, Peers: []NodeID{2, 3}, ElectionTick: 10, HeartbeatTick: 2, Storage: st, Rand: rng}},
		{"zero ElectionTick", Config{ID: 1, Peers: []NodeID{1}, ElectionTick: 0, HeartbeatTick: 1, Storage: st, Rand: rng}},
		{"zero HeartbeatTick", Config{ID: 1, Peers: []NodeID{1}, ElectionTick: 10, HeartbeatTick: 0, Storage: st, Rand: rng}},
		{"Heartbeat >= Election", Config{ID: 1, Peers: []NodeID{1}, ElectionTick: 5, HeartbeatTick: 5, Storage: st, Rand: rng}},
		{"nil storage", Config{ID: 1, Peers: []NodeID{1}, ElectionTick: 10, HeartbeatTick: 2, Storage: nil, Rand: rng}},
		{"nil rand", Config{ID: 1, Peers: []NodeID{1}, ElectionTick: 10, HeartbeatTick: 2, Storage: st, Rand: nil}},
	}

	for _, tc := range cases {
		if err := tc.cfg.Validate(); err == nil {
			t.Errorf("%s: expected validation error, got nil", tc.name)
		}
	}

	valid := Config{ID: 1, Peers: []NodeID{3, 1, 2, 1}, ElectionTick: 10, HeartbeatTick: 2, Storage: st, Rand: rng}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid config failed validation: %v", err)
	}
}

func TestSingleNodeElection(t *testing.T) {
	for _, preVote := range []bool{false, true} {
		st := NewMemoryStorage()
		r := mustNewRaft(t, Config{
			ID:            1,
			Peers:         []NodeID{1},
			ElectionTick:  10,
			HeartbeatTick: 2,
			PreVote:       preVote,
			CheckQuorum:   true,
			Storage:       st,
			Rand:          newTestRand(10),
		})

		if err := r.Step(Message{Type: MsgHup}); err != nil {
			t.Fatalf("Step(MsgHup) error = %v", err)
		}
		got := r.Status()
		if got.Role != RoleLeader || got.Term != 1 || got.Lead != 1 {
			t.Fatalf("preVote=%v: got status %+v, want Leader in term 1", preVote, got)
		}
		drainReadyMsgs(t, r, st)
		if r.HasReady() {
			t.Fatalf("expected HasReady() == false after Advance")
		}
	}
}

func TestVoteRulesAndLogUpToDate(t *testing.T) {
	st := NewMemoryStorage()
	// Node 1 has log up to (index=3, term=2).
	if err := st.Save(HardState{Term: 2}, []Entry{
		{Term: 1, Index: 1},
		{Term: 1, Index: 2},
		{Term: 2, Index: 3},
	}); err != nil {
		t.Fatalf("Save() error = %v", err)
	}

	r := mustNewRaft(t, Config{
		ID:            1,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  10,
		HeartbeatTick: 2,
		Storage:       st,
		Rand:          newTestRand(2),
	})

	// Reject stale term.
	_ = r.Step(Message{Type: MsgRequestVote, From: 2, To: 1, Term: 1, LogTerm: 2, Index: 3})
	msgs := drainReadyMsgs(t, r, st)
	if len(msgs) != 1 || !msgs[0].Reject || msgs[0].Term != 2 {
		t.Fatalf("stale term vote resp = %+v, want Reject=true Term=2", msgs)
	}

	// Reject term 3 candidate with older lastLogTerm (term=1, index=10 > 3).
	_ = r.Step(Message{Type: MsgRequestVote, From: 2, To: 1, Term: 3, LogTerm: 1, Index: 10})
	msgs = drainReadyMsgs(t, r, st)
	if len(msgs) != 1 || !msgs[0].Reject || msgs[0].Term != 3 {
		t.Fatalf("older LogTerm resp = %+v, want Reject=true Term=3", msgs)
	}

	// Reject term 3 candidate with same lastLogTerm (2) but shorter log (index=2 < 3).
	_ = r.Step(Message{Type: MsgRequestVote, From: 2, To: 1, Term: 3, LogTerm: 2, Index: 2})
	msgs = drainReadyMsgs(t, r, st)
	if len(msgs) != 1 || !msgs[0].Reject {
		t.Fatalf("shorter log resp = %+v, want Reject=true", msgs)
	}

	// Grant term 3 candidate with equal (LogTerm=2, Index=3).
	_ = r.Step(Message{Type: MsgRequestVote, From: 2, To: 1, Term: 3, LogTerm: 2, Index: 3})
	msgs = drainReadyMsgs(t, r, st)
	if len(msgs) != 1 || msgs[0].Reject || msgs[0].Term != 3 {
		t.Fatalf("up-to-date vote resp = %+v, want Reject=false Term=3", msgs)
	}

	// Same term: second candidate (3) must be rejected even with newer log.
	_ = r.Step(Message{Type: MsgRequestVote, From: 3, To: 1, Term: 3, LogTerm: 3, Index: 5})
	msgs = drainReadyMsgs(t, r, st)
	if len(msgs) != 1 || !msgs[0].Reject {
		t.Fatalf("second candidate in same term resp = %+v, want Reject=true", msgs)
	}

	// Duplicate request from candidate 2 in term 3 must still be granted.
	_ = r.Step(Message{Type: MsgRequestVote, From: 2, To: 1, Term: 3, LogTerm: 2, Index: 3})
	msgs = drainReadyMsgs(t, r, st)
	if len(msgs) != 1 || msgs[0].Reject {
		t.Fatalf("duplicate vote request resp = %+v, want Reject=false", msgs)
	}
}

func TestPersistVoteAcrossRestart(t *testing.T) {
	st := NewMemoryStorage()
	cfg := Config{
		ID:            1,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  10,
		HeartbeatTick: 2,
		Storage:       st,
		Rand:          newTestRand(3),
	}
	r := mustNewRaft(t, cfg)

	_ = r.Step(Message{Type: MsgRequestVote, From: 2, To: 1, Term: 1, LogTerm: 0, Index: 0})
	msgs := drainReadyMsgs(t, r, st)
	if len(msgs) != 1 || msgs[0].Reject {
		t.Fatalf("expected initial vote grant, got %+v", msgs)
	}

	// Recreate node from persisted storage (simulating crash + restart).
	cfg.Rand = newTestRand(4)
	restarted := mustNewRaft(t, cfg)

	// Must refuse vote to candidate 3 in term 1.
	_ = restarted.Step(Message{Type: MsgRequestVote, From: 3, To: 1, Term: 1, LogTerm: 0, Index: 0})
	msgs = drainReadyMsgs(t, restarted, st)
	if len(msgs) != 1 || !msgs[0].Reject {
		t.Fatalf("restarted node voted twice in term 1: %+v", msgs)
	}

	// Still grants idempotently to candidate 2 in term 1.
	_ = restarted.Step(Message{Type: MsgRequestVote, From: 2, To: 1, Term: 1, LogTerm: 0, Index: 0})
	msgs = drainReadyMsgs(t, restarted, st)
	if len(msgs) != 1 || msgs[0].Reject {
		t.Fatalf("restarted node refused original vote: %+v", msgs)
	}
}

func TestPreVoteDoesNotBumpTermOrDisruptLeader(t *testing.T) {
	st := NewMemoryStorage()
	r := mustNewRaft(t, Config{
		ID:            1,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  10,
		HeartbeatTick: 2,
		PreVote:       true,
		CheckQuorum:   true,
		Storage:       st,
		Rand:          newTestRand(5),
	})

	// Isolated follower ticking repeatedly with PreVote must not increment term.
	for i := 0; i < 60; i++ {
		r.Tick()
		msgs := drainReadyMsgs(t, r, st)
		for _, m := range msgs {
			if m.Type != MsgPreVote || m.Term != 1 {
				t.Fatalf("expected only MsgPreVote with Term=1, got %+v", m)
			}
		}
	}
	if st := r.Status(); st.Term != 0 || st.Role != RolePreCandidate {
		t.Fatalf("isolated PreCandidate state = %+v, want Term=0 Role=PreCandidate", st)
	}

	// Active follower receiving leader heartbeats ignores MsgPreVote and MsgRequestVote.
	_ = r.Step(Message{Type: MsgHeartbeat, From: 2, To: 1, Term: 2})
	drainReadyMsgs(t, r, st)
	if r.Status().Lead != 2 || r.Status().Term != 2 {
		t.Fatalf("expected follower to follow leader 2 in term 2, got %+v", r.Status())
	}

	_ = r.Step(Message{Type: MsgPreVote, From: 3, To: 1, Term: 99})
	_ = r.Step(Message{Type: MsgRequestVote, From: 3, To: 1, Term: 99})
	if msgs := drainReadyMsgs(t, r, st); len(msgs) != 0 {
		t.Fatalf("follower in CheckQuorum lease replied to vote request: %+v", msgs)
	}
	if r.Status().Term != 2 || r.Status().Lead != 2 {
		t.Fatalf("follower state disrupted while in lease: %+v", r.Status())
	}

	// PreCandidate receiving rejected MsgPreVoteResp with higher term updates its term.
	st2 := NewMemoryStorage()
	r2 := mustNewRaft(t, Config{
		ID:            1,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  10,
		HeartbeatTick: 2,
		PreVote:       true,
		Storage:       st2,
		Rand:          newTestRand(6),
	})
	_ = r2.Step(Message{Type: MsgHup})
	drainReadyMsgs(t, r2, st2)
	_ = r2.Step(Message{Type: MsgPreVoteResp, From: 2, To: 1, Term: 5, Reject: true})
	if r2.Status().Role != RoleFollower || r2.Status().Term != 5 {
		t.Fatalf("PreCandidate did not step up to term 5 follower: %+v", r2.Status())
	}
}

func TestCheckQuorumLeaderStepsDown(t *testing.T) {
	st := NewMemoryStorage()
	r := mustNewRaft(t, Config{
		ID:            1,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  10,
		HeartbeatTick: 2,
		PreVote:       false,
		CheckQuorum:   true,
		Storage:       st,
		Rand:          newTestRand(7),
	})

	_ = r.Step(Message{Type: MsgHup})
	drainReadyMsgs(t, r, st)
	_ = r.Step(Message{Type: MsgRequestVoteResp, From: 2, To: 1, Term: 1, Reject: false})
	drainReadyMsgs(t, r, st)
	if r.Status().Role != RoleLeader {
		t.Fatalf("expected Leader, got %+v", r.Status())
	}

	// With periodic quorum HeartbeatResp, leader stays Leader beyond ElectionTick.
	for i := 0; i < 15; i++ {
		r.Tick()
		drainReadyMsgs(t, r, st)
		if i%2 == 0 {
			_ = r.Step(Message{Type: MsgHeartbeatResp, From: 2, To: 1, Term: 1})
		}
	}
	if r.Status().Role != RoleLeader {
		t.Fatalf("expected Leader to stay Leader with active quorum, got %+v", r.Status())
	}

	// Without HeartbeatResp for ElectionTick ticks, leader must step down.
	for i := 0; i < 15; i++ {
		r.Tick()
		drainReadyMsgs(t, r, st)
	}
	if got := r.Status(); got.Role != RoleFollower || got.Lead != None {
		t.Fatalf("expected isolated CheckQuorum leader to step down, got %+v", got)
	}
}

func TestCandidateStepsDownOnMajorityReject(t *testing.T) {
	st := NewMemoryStorage()
	r := mustNewRaft(t, Config{
		ID:            1,
		Peers:         []NodeID{1, 2, 3},
		ElectionTick:  10,
		HeartbeatTick: 2,
		PreVote:       false,
		Storage:       st,
		Rand:          newTestRand(8),
	})

	_ = r.Step(Message{Type: MsgHup})
	drainReadyMsgs(t, r, st)
	if r.Status().Role != RoleCandidate {
		t.Fatalf("expected Candidate, got %+v", r.Status())
	}

	// 2 rejections out of 3 voters means quorum (2) is unreachable -> step down immediately.
	_ = r.Step(Message{Type: MsgRequestVoteResp, From: 2, To: 1, Term: 1, Reject: true})
	_ = r.Step(Message{Type: MsgRequestVoteResp, From: 3, To: 1, Term: 1, Reject: true})
	if r.Status().Role != RoleFollower {
		t.Fatalf("expected Candidate to step down on majority reject, got %+v", r.Status())
	}
}
