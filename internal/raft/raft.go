package raft

import "slices"

const defaultMaxSizePerMsg uint64 = 1 << 20 // 1 MiB

// Raft implements the sans-I/O consensus state machine (Peer).
type Raft struct {
	id       NodeID
	voters   []NodeID
	voterSet map[NodeID]bool

	raftLog    *raftLog
	rng        Rand
	maxMsgSize uint64

	electionTimeout           int
	heartbeatTimeout          int
	randomizedElectionTimeout int
	preVote                   bool
	checkQuorum               bool

	term          uint64
	vote          NodeID
	prevHardState HardState

	role             Role
	lead             NodeID
	electionElapsed  int
	heartbeatElapsed int

	votes map[NodeID]bool
	prs   map[NodeID]*Progress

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
	rl, err := newRaftLog(cfg.Storage)
	if err != nil {
		return nil, err
	}
	if hs.Commit > rl.committed {
		rl.commitTo(hs.Commit)
	}

	maxMsgSize := cfg.MaxSizePerMsg
	if maxMsgSize == 0 {
		maxMsgSize = defaultMaxSizePerMsg
	}

	voters, voterSet := normalizePeers(cfg.Peers)
	r := &Raft{
		id:               cfg.ID,
		voters:           voters,
		voterSet:         voterSet,
		raftLog:          rl,
		rng:              cfg.Rand,
		maxMsgSize:       maxMsgSize,
		electionTimeout:  cfg.ElectionTick,
		heartbeatTimeout: cfg.HeartbeatTick,
		preVote:          cfg.PreVote,
		checkQuorum:      cfg.CheckQuorum,
		term:             hs.Term,
		vote:             hs.Vote,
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
		Commit:  r.raftLog.committed,
		Applied: r.raftLog.applied,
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
	case MsgPropose:
		if r.role != RoleLeader {
			return ErrNotLeader
		}
		if len(msg.Entries) == 0 {
			return nil
		}
		r.appendEntry(msg.Entries...)
		r.maybeCommit()
		r.broadcastAppend()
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
		case MsgAppend:
			r.send(Message{
				Type:   MsgAppendResp,
				To:     msg.From,
				Term:   r.term,
				Index:  msg.Index,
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
	case MsgAppend:
		r.handleAppendEntries(msg)
	case MsgAppendResp:
		r.handleAppendResp(msg)
	case MsgHeartbeat:
		r.handleHeartbeat(msg)
	case MsgHeartbeatResp:
		r.handleHeartbeatResp(msg)
	}
	return nil
}

// HasReady reports whether there are pending state changes, entries, or outbound messages.
func (r *Raft) HasReady() bool {
	return !r.hardState().Equal(r.prevHardState) ||
		r.raftLog.hasUnstableEntries() ||
		r.raftLog.hasNextEntries() ||
		len(r.msgs) > 0
}

// Ready returns the pending HardState, unstable Entries, CommittedEntries, and outbound Messages.
func (r *Raft) Ready() Ready {
	var rd Ready
	hs := r.hardState()
	if !hs.Equal(r.prevHardState) {
		rd.HardState = hs
	}
	rd.Entries = r.raftLog.unstableEntries()
	rd.CommittedEntries = r.raftLog.nextEntries()
	if len(r.msgs) > 0 {
		rd.Messages = slices.Clone(r.msgs)
	}
	rd.MustSync = hs.Term != r.prevHardState.Term || hs.Vote != r.prevHardState.Vote || len(rd.Entries) > 0
	return rd
}

// Advance notifies Raft that the caller has persisted, dispatched, and applied the state in rd.
func (r *Raft) Advance(rd Ready) {
	if !rd.HardState.IsEmpty() {
		r.prevHardState = rd.HardState
	}
	if len(rd.Entries) > 0 {
		last := rd.Entries[len(rd.Entries)-1]
		r.raftLog.stableTo(last.Index, last.Term)
	}
	if len(rd.CommittedEntries) > 0 {
		r.raftLog.appliedTo(rd.CommittedEntries[len(rd.CommittedEntries)-1].Index)
	}
	r.msgs = nil
}

func (r *Raft) hardState() HardState {
	return HardState{
		Term:   r.term,
		Vote:   r.vote,
		Commit: r.raftLog.committed,
	}
}

func (r *Raft) quorum() int {
	return len(r.voters)/2 + 1
}

func (r *Raft) resetRandomizedElectionTimeout() {
	r.randomizedElectionTimeout = r.electionTimeout + r.rng.IntN(r.electionTimeout)
}

func (r *Raft) resetProgress() {
	lastIdx := r.raftLog.lastIndex()
	r.prs = make(map[NodeID]*Progress, len(r.voters))
	for _, id := range r.voters {
		pr := &Progress{Next: lastIdx + 1}
		if id == r.id {
			pr.Match = lastIdx
			pr.RecentActive = true
		}
		r.prs[id] = pr
	}
}

func (r *Raft) resetRecentActive() {
	for _, id := range r.voters {
		if pr, ok := r.prs[id]; ok {
			pr.RecentActive = (id == r.id)
		}
	}
}

func (r *Raft) hasQuorumActive() bool {
	if r.prs == nil {
		return false
	}
	if self, ok := r.prs[r.id]; ok {
		self.RecentActive = true
	}
	active := 0
	for _, id := range r.voters {
		if pr := r.prs[id]; pr != nil && pr.RecentActive {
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
	r.prs = nil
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
	r.prs = nil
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
	r.prs = nil
	r.resetRandomizedElectionTimeout()
}

func (r *Raft) becomeLeader() {
	r.role = RoleLeader
	r.lead = r.id
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.votes = nil
	r.resetProgress()

	// Append an empty no-op entry in the new term so entries from prior terms
	// can be committed indirectly once this no-op reaches a majority (Figure 8).
	r.appendEntry(Entry{Type: EntryNoOp})
	r.maybeCommit()
	r.broadcastAppend()
}

func (r *Raft) appendEntry(ents ...Entry) {
	lastIdx := r.raftLog.lastIndex()
	prepared := make([]Entry, len(ents))
	for i, e := range ents {
		prepared[i] = e.Clone()
		prepared[i].Term = r.term
		prepared[i].Index = lastIdx + 1 + uint64(i)
	}
	newLast := r.raftLog.append(prepared...)
	if pr := r.prs[r.id]; pr != nil {
		pr.maybeUpdate(newLast)
	}
}

func (r *Raft) maybeCommit() bool {
	if len(r.voters) == 0 || r.prs == nil {
		return false
	}
	matches := make([]uint64, len(r.voters))
	for i, id := range r.voters {
		if pr := r.prs[id]; pr != nil {
			matches[i] = pr.Match
		}
	}
	slices.Sort(matches)
	mci := matches[len(matches)-r.quorum()]
	if mci <= r.raftLog.committed {
		return false
	}
	// Figure 8 rule: leader only commits entries from its own current term.
	term, err := r.raftLog.term(mci)
	if err != nil || term != r.term {
		return false
	}
	r.raftLog.commitTo(mci)
	return true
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

func (r *Raft) broadcastAppend() {
	for _, peer := range r.voters {
		if peer == r.id {
			continue
		}
		r.sendAppend(peer)
	}
}

func (r *Raft) sendAppend(to NodeID) {
	pr := r.prs[to]
	if pr == nil || to == r.id {
		return
	}
	prevIdx := pr.Next - 1
	prevTerm, err := r.raftLog.term(prevIdx)
	if err != nil {
		return
	}
	ents, err := r.raftLog.entries(pr.Next, r.maxMsgSize)
	if err != nil {
		return
	}
	r.send(Message{
		Type:    MsgAppend,
		To:      to,
		Term:    r.term,
		Index:   prevIdx,
		LogTerm: prevTerm,
		Entries: ents,
		Commit:  r.raftLog.committed,
	})
}

func (r *Raft) broadcastHeartbeat() {
	for _, peer := range r.voters {
		if peer == r.id {
			continue
		}
		var commit uint64
		if pr := r.prs[peer]; pr != nil {
			commit = min(pr.Match, r.raftLog.committed)
		}
		r.send(Message{
			Type:   MsgHeartbeat,
			To:     peer,
			Term:   r.term,
			Commit: commit,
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

func (r *Raft) handleAppendEntries(msg Message) {
	if r.role != RoleFollower {
		r.becomeFollower(msg.Term, msg.From)
	} else {
		r.lead = msg.From
		r.electionElapsed = 0
	}

	if msg.Index < r.raftLog.committed && msg.Index+uint64(len(msg.Entries)) <= r.raftLog.committed {
		r.send(Message{
			Type:   MsgAppendResp,
			To:     msg.From,
			Term:   r.term,
			Index:  r.raftLog.committed,
			Reject: false,
		})
		return
	}

	if lastNew, ok := r.raftLog.maybeAppend(msg.Index, msg.LogTerm, msg.Commit, msg.Entries...); ok {
		r.send(Message{
			Type:   MsgAppendResp,
			To:     msg.From,
			Term:   r.term,
			Index:  lastNew,
			Reject: false,
		})
		return
	}

	lastIdx := r.raftLog.lastIndex()
	if msg.Index > lastIdx {
		r.send(Message{
			Type:          MsgAppendResp,
			To:            msg.From,
			Term:          r.term,
			Index:         msg.Index,
			Reject:        true,
			ConflictTerm:  0,
			ConflictIndex: lastIdx + 1,
		})
		return
	}

	conflictTerm, _ := r.raftLog.term(msg.Index)
	conflictIndex := r.raftLog.findFirstIndexOfTerm(conflictTerm, msg.Index)
	r.send(Message{
		Type:          MsgAppendResp,
		To:            msg.From,
		Term:          r.term,
		Index:         msg.Index,
		Reject:        true,
		ConflictTerm:  conflictTerm,
		ConflictIndex: conflictIndex,
	})
}

func (r *Raft) handleAppendResp(msg Message) {
	if r.role != RoleLeader {
		return
	}
	pr := r.prs[msg.From]
	if pr == nil {
		return
	}
	pr.RecentActive = true

	if !msg.Reject {
		if pr.maybeUpdate(msg.Index) {
			if r.maybeCommit() {
				r.broadcastAppend()
			}
		}
		if pr.Next <= r.raftLog.lastIndex() {
			r.sendAppend(msg.From)
		}
		return
	}

	// Ignore stale reject responses for already-matched prefixes.
	if msg.Index < pr.Match || (pr.Match > 0 && msg.Index == pr.Match) {
		return
	}

	var next uint64
	if msg.ConflictTerm == 0 {
		next = msg.ConflictIndex
	} else if lastOfTerm, ok := r.raftLog.findLastIndexOfTerm(msg.ConflictTerm); ok {
		next = lastOfTerm + 1
	} else {
		next = msg.ConflictIndex
	}

	minNext := max(uint64(1), pr.Match+1)
	maxNext := r.raftLog.lastIndex() + 1
	if next < minNext {
		next = minNext
	}
	if next > maxNext {
		next = maxNext
	}
	pr.Next = next
	r.sendAppend(msg.From)
}

func (r *Raft) handleHeartbeat(msg Message) {
	if r.role != RoleFollower {
		r.becomeFollower(msg.Term, msg.From)
	} else {
		r.lead = msg.From
		r.electionElapsed = 0
	}
	r.raftLog.commitTo(min(msg.Commit, r.raftLog.lastIndex()))
	r.send(Message{
		Type: MsgHeartbeatResp,
		To:   msg.From,
		Term: r.term,
	})
}

func (r *Raft) handleHeartbeatResp(msg Message) {
	if r.role != RoleLeader {
		return
	}
	pr := r.prs[msg.From]
	if pr == nil {
		return
	}
	pr.RecentActive = true
	if pr.Match < r.raftLog.lastIndex() {
		r.sendAppend(msg.From)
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
	return r.raftLog.lastIndex(), r.raftLog.lastTerm()
}

func (r *Raft) isUpToDate(candidateTerm, candidateIndex uint64) bool {
	lastIdx, lastTerm := r.lastIndexAndTerm()
	return candidateTerm > lastTerm || (candidateTerm == lastTerm && candidateIndex >= lastIdx)
}

func (r *Raft) send(msg Message) {
	msg.From = r.id
	r.msgs = append(r.msgs, msg)
}
