package graft

// heartbeat sends AppendEntries to every peer, replicating missing entries and
// asserting leadership (§5.2, §5.3).
func (n *nodeState) heartbeat() []Output {
	l, ok := n.role.(*leader)
	if !ok {
		return nil // no longer leader
	}
	out := make([]Output, 0, len(n.peers))
	for _, p := range n.peers {
		next := l.nextIndex[p]
		if next == 0 || next > n.persistent.log.lastIndex()+1 {
			panic("graft: follower nextIndex out of bounds")
		}
		prev := next - 1
		out = append(out, n.send(p, &AppendEntries{
			Entries:      n.persistent.log.fromIndex(next),
			Term:         n.persistent.currentTerm,
			PrevLogIndex: prev,
			PrevLogTerm:  n.persistent.log.termAt(prev),
			LeaderCommit: n.volatile.commitIndex,
		}))
	}
	return out
}

// onAppendEntries handles heartbeats and replication alike (§5.3): first recognize the
// leader, then process the log.
func (n *nodeState) onAppendEntries(from NodeID, m *AppendEntries) []Output {
	// 1. Leader: reject a stale one, otherwise follow it (§5.2).
	if m.Term < n.persistent.currentTerm {
		return []Output{
			n.send(from, &AppendEntriesResponse{
				Term:       n.persistent.currentTerm,
				MatchIndex: 0,
				Success:    false,
			}),
		}
	}
	// Same term as ours (onReceive already stepped down on higher terms): the sender is
	// the legitimate leader. Candidates give up; everyone records it and resets the timer.
	n.becomeFollower(m.Term, from)
	var matchIndex Index
	success := n.appendEntries(m)
	if success {
		matchIndex = m.PrevLogIndex + Index(len(m.Entries))
	}

	// 2. Log: consistency check, append, commit.
	return []Output{
		n.send(from, &AppendEntriesResponse{
			Term:       n.persistent.currentTerm,
			MatchIndex: matchIndex,
			Success:    success,
		}),
	}
}

// onAppendEntriesResponse records the peer as active for CheckQuorum. Any response of the
// current term counts, success or not: it proves the peer is reachable. Replication
// (nextIndex, matchIndex, commit) comes next.
func (n *nodeState) onAppendEntriesResponse(from NodeID, m *AppendEntriesResponse) []Output {
	l, ok := n.role.(*leader)
	if !ok || m.Term != n.persistent.currentTerm {
		return nil // no longer leader, or late reply to an older leadership
	}
	l.recentActive[from] = struct{}{}

	// l.
	/*
		• If successful: update nextIndex and matchIndex for
		follower (§5.3)
		• If AppendEntries fails because of log inconsistency:
		decrement nextIndex and retry (§5.3)
		• If there exists an N such that N > commitIndex, a majority
		of matchIndex[i] ≥ N, and log[N].term == currentTerm:
		set commitIndex = N (§5.3, §5.4)
	*/

	return nil
}
