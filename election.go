package graft

// campaign starts an election (§5.2). Triggered when the election timer expires without
// hearing from a leader: become candidate (term+1, vote for self, reset timer), then ask
// every peer for its vote. The candidate's last log position lets voters check that its
// log is up to date. A single-node cluster already has a majority and wins immediately.
func (n *nodeState) campaign() []Output {
	n.becomeCandidate()
	if n.quorum() == 1 {
		n.becomeLeader()
		return nil
	}
	out := make([]Output, 0, len(n.peers))
	for _, p := range n.peers {
		out = append(out, n.send(p, &RequestVote{
			Term:         n.persistent.currentTerm,
			CandidateID:  n.id,
			LastLogIndex: n.lastLogIndex(),
			LastLogTerm:  n.lastLogTerm(),
		}))
	}
	return out
}

// onRequestVote decides whether to vote for a candidate (§5.2, §5.4.1). The reply always
// carries our term, so a stale candidate learns it is behind.
func (n *nodeState) onRequestVote(from NodeID, m *RequestVote) []Output {
	p := &n.persistent

	// Only vote in our current term: a lower term is a stale candidate; a higher one was
	// already adopted by onReceive, so here it can only be equal.
	sameTerm := m.Term == p.currentTerm
	// At most one vote per term: this guarantees at most one leader per term (Election
	// Safety). Re-voting for the same candidate is fine (duplicated request).
	canVote := p.votedFor == None || p.votedFor == m.CandidateID
	// The candidate's log must be at least as up to date as ours, so that a leader always
	// holds every committed entry (§5.4.1).
	logOK := n.isUpToDate(m.LastLogTerm, m.LastLogIndex)

	grant := sameTerm && canVote && logOK
	if grant {
		p.votedFor = m.CandidateID // persisted by Step
		n.resetTimer()             // don't start a competing election
	}
	return []Output{
		n.send(from, &RequestVoteResponse{
			Term:        p.currentTerm,
			VoteGranted: grant,
		}),
	}
}

// onRequestVoteResponse counts votes; a majority makes us leader (§5.2).
func (n *nodeState) onRequestVoteResponse(from NodeID, m *RequestVoteResponse) []Output {
	switch r := n.role.(type) {
	case *follower, *leader:
		return nil // election already over: lost or won
	case *candidate:
		return n.countVote(r, from, m)
	}
	return nil
}

// countVote records a granted vote for the current term and wins on majority.
func (n *nodeState) countVote(c *candidate, from NodeID, m *RequestVoteResponse) []Output {
	if m.Term != n.persistent.currentTerm || !m.VoteGranted {
		return nil // late reply from an older election, or refusal
	}
	c.granted[from] = struct{}{} // a set: a duplicated response counts once
	if len(c.granted) < n.quorum() {
		return nil
	}
	// Majority: become leader and assert it right away with heartbeats.
	n.becomeLeader()
	return n.heartbeat()
}

// isUpToDate reports whether a log ending at (term, index) is at least as up to date as
// ours (§5.4.1): the later last term wins; with equal last terms, the longer log wins.
//
//	ours:      terms [1,1,2]      last = (term 2, index 3)
//	candidate: terms [1,1,1,1,1]  last = (term 1, index 5)  → not up to date
func (n *nodeState) isUpToDate(term Term, index Index) bool {
	if term != n.lastLogTerm() {
		return term > n.lastLogTerm()
	}
	return index >= n.lastLogIndex()
}
