package raft

import "slices"

// Raft implements the sans-I/O consensus state machine (Peer).
type Raft struct {
	id       NodeID
	voters   []NodeID
	voterSet map[NodeID]bool

	storage Storage
	rng     Rand

	electionTimeout           int
	heartbeatTimeout          int
	randomizedElectionTimeout int
	preVote                   bool
	checkQuorum               bool

	term          uint64
	vote          NodeID
	commit        uint64
	applied       uint64
	prevHardState HardState

	role             Role
	lead             NodeID
	electionElapsed  int
	heartbeatElapsed int

	votes        map[NodeID]bool
	recentActive map[NodeID]bool

	msgs []Message
}

// NewRaft constructs a Raft Peer initialized from persisted Storage state and cfg.
func NewRaft(cfg Config) (*Raft, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	hs, _, _, err := cfg.Storage.Load()
	if err != nil {
		return nil, err
	}

	voters, voterSet := normalizePeers(cfg.Peers)
	r := &Raft{
		id:               cfg.ID,
		voters:           voters,
		voterSet:         voterSet,
		storage:          cfg.Storage,
		rng:              cfg.Rand,
		electionTimeout:  cfg.ElectionTick,
		heartbeatTimeout: cfg.HeartbeatTick,
		preVote:          cfg.PreVote,
		checkQuorum:      cfg.CheckQuorum,
		term:             hs.Term,
		vote:             hs.Vote,
		commit:           hs.Commit,
		prevHardState:    hs,
		role:             RoleFollower,
		lead:             None,
	}
	r.resetRandomizedElectionTimeout()
	return r, nil
}

// ID returns the node's unique identifier.
func (r *Raft) ID() NodeID {
	return r.id
}

// Status returns a point-in-time snapshot of the node's consensus state.
func (r *Raft) Status() Status {
	return Status{
		ID:      r.id,
		Role:    r.role,
		Term:    r.term,
		Lead:    r.lead,
		Commit:  r.commit,
		Applied: r.applied,
	}
}

// Tick advances the logical consensus clock by one tick.
func (r *Raft) Tick() {
	if r.role == RoleLeader {
		r.tickLeader()
		return
	}
	r.tickElection()
}

func (r *Raft) tickElection() {
	r.electionElapsed++
	if r.electionElapsed >= r.randomizedElectionTimeout {
		r.electionElapsed = 0
		if r.voterSet[r.id] {
			r.campaign()
		}
	}
}

func (r *Raft) tickLeader() {
	r.electionElapsed++
	if r.electionElapsed >= r.electionTimeout {
		r.electionElapsed = 0
		if r.checkQuorum {
			if !r.hasQuorumActive() {
				r.becomeFollower(r.term, None)
				return
			}
			r.resetRecentActive()
		}
	}

	r.heartbeatElapsed++
	if r.heartbeatElapsed >= r.heartbeatTimeout {
		r.heartbeatElapsed = 0
		r.broadcastHeartbeat()
	}
}

// Step processes an incoming Raft RPC or local trigger synchronously.
func (r *Raft) Step(msg Message) error {
	switch msg.Type {
	case MsgHup:
		if r.role != RoleLeader && r.voterSet[r.id] {
			r.campaign()
		}
		return nil
	case MsgBeat:
		if r.role == RoleLeader {
			r.broadcastHeartbeat()
		}
		return nil
	}

	// CheckQuorum lease protection: while hearing regularly from a valid leader,
	// ignore vote requests so partitioned nodes cannot disrupt a healthy cluster.
	if msg.Type == MsgPreVote || msg.Type == MsgRequestVote {
		inLease := r.checkQuorum && r.lead != None && r.electionElapsed < r.electionTimeout
		if inLease {
			return nil
		}
	}

	// PreVote messages never mutate r.term, r.vote, or step down an active node unless
	// a PreCandidate receives a rejection carrying a strictly higher term.
	if msg.Type == MsgPreVote {
		r.handlePreVote(msg)
		return nil
	}
	if msg.Type == MsgPreVoteResp {
		r.handlePreVoteResp(msg)
		return nil
	}

	// Standard Raft term rules for all remaining RPCs.
	if msg.Term > r.term {
		switch msg.Type {
		case MsgHeartbeat, MsgAppend, MsgInstallSnapshot:
			r.becomeFollower(msg.Term, msg.From)
		default:
			r.becomeFollower(msg.Term, None)
		}
	} else if msg.Term < r.term {
		switch msg.Type {
		case MsgRequestVote:
			r.send(Message{
				Type:   MsgRequestVoteResp,
				To:     msg.From,
				Term:   r.term,
				Reject: true,
			})
		case MsgHeartbeat:
			r.send(Message{
				Type: MsgHeartbeatResp,
				To:   msg.From,
				Term: r.term,
			})
		}
		return nil
	}

	switch msg.Type {
	case MsgRequestVote:
		r.handleRequestVote(msg)
	case MsgRequestVoteResp:
		r.handleRequestVoteResp(msg)
	case MsgHeartbeat:
		r.handleHeartbeat(msg)
	case MsgHeartbeatResp:
		r.handleHeartbeatResp(msg)
	}
	return nil
}

// HasReady reports whether there are pending state changes or outbound messages to persist/send.
func (r *Raft) HasReady() bool {
	return !r.hardState().Equal(r.prevHardState) || len(r.msgs) > 0
}

// Ready returns the pending HardState update and outbound messages produced since the last Advance.
func (r *Raft) Ready() Ready {
	var rd Ready
	hs := r.hardState()
	if !hs.Equal(r.prevHardState) {
		rd.HardState = hs
		rd.MustSync = hs.Term != r.prevHardState.Term || hs.Vote != r.prevHardState.Vote
	}
	if len(r.msgs) > 0 {
		rd.Messages = slices.Clone(r.msgs)
	}
	return rd
}

// Advance notifies Raft that the caller has persisted and dispatched the state in rd.
func (r *Raft) Advance(rd Ready) {
	if !rd.HardState.IsEmpty() {
		r.prevHardState = rd.HardState
	}
	r.msgs = nil
}

func (r *Raft) hardState() HardState {
	return HardState{
		Term:   r.term,
		Vote:   r.vote,
		Commit: r.commit,
	}
}

func (r *Raft) quorum() int {
	return len(r.voters)/2 + 1
}

func (r *Raft) resetRandomizedElectionTimeout() {
	r.randomizedElectionTimeout = r.electionTimeout + r.rng.IntN(r.electionTimeout)
}

func (r *Raft) resetRecentActive() {
	r.recentActive = make(map[NodeID]bool, len(r.voters))
	r.recentActive[r.id] = true
}

func (r *Raft) hasQuorumActive() bool {
	if r.recentActive == nil {
		return false
	}
	r.recentActive[r.id] = true
	active := 0
	for _, id := range r.voters {
		if r.recentActive[id] {
			active++
		}
	}
	return active >= r.quorum()
}

func (r *Raft) becomeFollower(term uint64, lead NodeID) {
	r.role = RoleFollower
	r.lead = lead
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.votes = nil
	r.recentActive = nil
	r.resetRandomizedElectionTimeout()

	if term != r.term {
		r.term = term
		r.vote = None
	}
}

func (r *Raft) becomePreCandidate() {
	r.role = RolePreCandidate
	r.lead = None
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.votes = make(map[NodeID]bool, len(r.voters))
	r.recentActive = nil
	r.resetRandomizedElectionTimeout()
}

func (r *Raft) becomeCandidate() {
	r.role = RoleCandidate
	r.lead = None
	r.term++
	r.vote = r.id
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.votes = make(map[NodeID]bool, len(r.voters))
	r.recentActive = nil
	r.resetRandomizedElectionTimeout()
}

func (r *Raft) becomeLeader() {
	r.role = RoleLeader
	r.lead = r.id
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.votes = nil
	r.resetRecentActive()
	r.broadcastHeartbeat()
}

func (r *Raft) campaign() {
	if r.preVote {
		r.startPreElection()
		return
	}
	r.startElection()
}

func (r *Raft) startPreElection() {
	r.becomePreCandidate()
	r.votes[r.id] = true
	if r.quorum() == 1 {
		r.startElection()
		return
	}

	lastIdx, lastTerm := r.lastIndexAndTerm()
	nextTerm := r.term + 1
	for _, peer := range r.voters {
		if peer == r.id {
			continue
		}
		r.send(Message{
			Type:    MsgPreVote,
			To:      peer,
			Term:    nextTerm,
			LogTerm: lastTerm,
			Index:   lastIdx,
		})
	}
}

func (r *Raft) startElection() {
	r.becomeCandidate()
	r.votes[r.id] = true
	if r.quorum() == 1 {
		r.becomeLeader()
		return
	}

	lastIdx, lastTerm := r.lastIndexAndTerm()
	for _, peer := range r.voters {
		if peer == r.id {
			continue
		}
		r.send(Message{
			Type:    MsgRequestVote,
			To:      peer,
			Term:    r.term,
			LogTerm: lastTerm,
			Index:   lastIdx,
		})
	}
}

func (r *Raft) broadcastHeartbeat() {
	for _, peer := range r.voters {
		if peer == r.id {
			continue
		}
		r.send(Message{
			Type:   MsgHeartbeat,
			To:     peer,
			Term:   r.term,
			Commit: r.commit,
		})
	}
}

func (r *Raft) handlePreVote(msg Message) {
	canGrant := (msg.Term > r.term || (msg.Term == r.term && (r.vote == None || r.vote == msg.From))) &&
		r.isUpToDate(msg.LogTerm, msg.Index)
	if canGrant {
		r.send(Message{
			Type:   MsgPreVoteResp,
			To:     msg.From,
			Term:   msg.Term,
			Reject: false,
		})
		return
	}
	r.send(Message{
		Type:   MsgPreVoteResp,
		To:     msg.From,
		Term:   r.term,
		Reject: true,
	})
}

func (r *Raft) handlePreVoteResp(msg Message) {
	if r.role != RolePreCandidate {
		return
	}
	if msg.Reject && msg.Term > r.term {
		r.becomeFollower(msg.Term, None)
		return
	}
	if !msg.Reject && msg.Term != r.term+1 {
		return
	}
	if !r.voterSet[msg.From] {
		return
	}

	r.votes[msg.From] = !msg.Reject
	granted, rejected := r.tallyVotes()
	if granted >= r.quorum() {
		r.startElection()
	} else if rejected > len(r.voters)-r.quorum() {
		r.becomeFollower(r.term, None)
	}
}

func (r *Raft) handleRequestVote(msg Message) {
	canVote := (r.vote == None || r.vote == msg.From) && r.isUpToDate(msg.LogTerm, msg.Index)
	if canVote {
		r.vote = msg.From
		r.electionElapsed = 0
		r.send(Message{
			Type:   MsgRequestVoteResp,
			To:     msg.From,
			Term:   r.term,
			Reject: false,
		})
		return
	}
	r.send(Message{
		Type:   MsgRequestVoteResp,
		To:     msg.From,
		Term:   r.term,
		Reject: true,
	})
}

func (r *Raft) handleRequestVoteResp(msg Message) {
	if r.role != RoleCandidate || !r.voterSet[msg.From] {
		return
	}
	r.votes[msg.From] = !msg.Reject
	granted, rejected := r.tallyVotes()
	if granted >= r.quorum() {
		r.becomeLeader()
	} else if rejected > len(r.voters)-r.quorum() {
		r.becomeFollower(r.term, None)
	}
}

func (r *Raft) handleHeartbeat(msg Message) {
	if r.role != RoleFollower {
		r.becomeFollower(msg.Term, msg.From)
	} else {
		r.lead = msg.From
		r.electionElapsed = 0
	}
	r.send(Message{
		Type: MsgHeartbeatResp,
		To:   msg.From,
		Term: r.term,
	})
}

func (r *Raft) handleHeartbeatResp(msg Message) {
	if r.role == RoleLeader && r.voterSet[msg.From] {
		if r.recentActive == nil {
			r.resetRecentActive()
		}
		r.recentActive[msg.From] = true
	}
}

func (r *Raft) tallyVotes() (granted, rejected int) {
	for _, id := range r.voters {
		v, voted := r.votes[id]
		if !voted {
			continue
		}
		if v {
			granted++
		} else {
			rejected++
		}
	}
	return granted, rejected
}

func (r *Raft) lastIndexAndTerm() (uint64, uint64) {
	lastIdx, err := r.storage.LastIndex()
	if err != nil {
		return 0, 0
	}
	lastTerm, err := r.storage.Term(lastIdx)
	if err != nil {
		return 0, 0
	}
	return lastIdx, lastTerm
}

func (r *Raft) isUpToDate(candidateTerm, candidateIndex uint64) bool {
	lastIdx, lastTerm := r.lastIndexAndTerm()
	return candidateTerm > lastTerm || (candidateTerm == lastTerm && candidateIndex >= lastIdx)
}

func (r *Raft) send(msg Message) {
	msg.From = r.id
	r.msgs = append(r.msgs, msg)
}
