package graft

// preCampaign polls peers before a real election (thesis §9.6). Triggered when the
// election timer expires: become pre-candidate (term and vote unchanged, nothing to
// persist), then ask every peer whether it would vote for us at currentTerm+1. A node that
// cannot win (partitioned, stale log) thus never bumps its term nor disrupts the leader.
// A cluster configured with no peers (not an isolated node: its peers are still listed)
// cannot be refused and goes straight to the real election.
func (n *nodeState) preCampaign() []Output {
	n.becomePreCandidate()
	if n.quorum() == 1 {
		return n.campaign()
	}
	out := make([]Output, 0, len(n.peers))
	for _, p := range n.peers {
		out = append(out, n.send(p, &PreVote{
			Term:         n.persistent.currentTerm + 1,
			LastLogIndex: n.lastLogIndex(),
			LastLogTerm:  n.lastLogTerm(),
		}))
	}
	return out
}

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
	canVote := p.votedFor == None || p.votedFor == from
	// The candidate's log must be at least as up to date as ours, so that a leader always
	// holds every committed entry (§5.4.1).
	logOK := n.isUpToDate(m.LastLogTerm, m.LastLogIndex)

	grant := sameTerm && canVote && logOK
	if grant {
		p.votedFor = from // persisted by Step
		n.resetTimer()    // don't start a competing election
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
	if c, ok := n.role.(*candidate); ok {
		return n.countVote(c, from, m)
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

// onPreVote answers "would you vote for me at m.Term?" (thesis §9.6). It never changes
// our state: no term, no vote, no timer reset. A grant replies with the proposed term so
// the pre-candidate can match it; a refusal replies with our term so a stale
// pre-candidate catches up (see PreVoteResponse.term).
func (n *nodeState) onPreVote(from NodeID, m *PreVote) []Output {
	p := &n.persistent

	// The proposed term must be ahead of ours, otherwise the real RequestVote would fail.
	termOK := m.Term > p.currentTerm
	// Refuse while a leader is alive: this is what prevents disruptions. A leader always
	// refuses; a follower refuses if it heard from a leader within the election timeout.
	_, isLeader := n.role.(*leader)
	noLeader := !isLeader && (n.lead == None || n.elapsed >= ElectionTicks)
	// Same rule as RequestVote: the candidate's log must be at least as up to date (§5.4.1).
	logOK := n.isUpToDate(m.LastLogTerm, m.LastLogIndex)

	if termOK && noLeader && logOK {
		return []Output{
			n.send(from, &PreVoteResponse{
				Term:        m.Term,
				VoteGranted: true,
			}),
		}
	}
	return []Output{
		n.send(from, &PreVoteResponse{
			Term:        p.currentTerm,
			VoteGranted: false,
		}),
	}
}

// onPreVoteResponse counts pre-votes; a majority starts the real election.
func (n *nodeState) onPreVoteResponse(from NodeID, m *PreVoteResponse) []Output {
	if c, ok := n.role.(*preCandidate); ok {
		return n.countPreVote(c, from, m)
	}
	return nil // no longer polling: stepped down, or already campaigning
}

// countPreVote records a grant for our proposed term and campaigns on majority.
func (n *nodeState) countPreVote(c *preCandidate, from NodeID, m *PreVoteResponse) []Output {
	if m.Term != n.persistent.currentTerm+1 || !m.VoteGranted {
		return nil // late reply from an older poll, or refusal
	}
	c.granted[from] = struct{}{} // a set: a duplicated response counts once
	if len(c.granted) < n.quorum() {
		return nil
	}
	// Majority would vote for us: run the real election (term+1, RequestVote).
	return n.campaign()
}
