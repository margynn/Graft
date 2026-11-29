package graft

// heartbeat sends an empty AppendEntries to every peer to assert leadership (§5.2).
func (n *nodeState) heartbeat() []Output {
	out := make([]Output, 0, len(n.peers))
	for _, p := range n.peers {
		out = append(out, n.send(p, &AppendEntries{
			Entries:      nil,
			Term:         n.persistent.currentTerm,
			PrevLogIndex: n.persistent.log.lastIndex(),
			PrevLogTerm:  n.persistent.log.lastTerm(),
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
				Term:    n.persistent.currentTerm,
				Success: false,
			}),
		}
	}
	// Same term as ours (onReceive already stepped down on higher terms): the sender is
	// the legitimate leader. Candidates give up; everyone records it and resets the timer.
	n.becomeFollower(m.Term, from)

	// 2. Log: consistency check, append, commit.
	return []Output{
		n.send(from, &AppendEntriesResponse{
			Term:    n.persistent.currentTerm,
			Success: n.appendEntries(m),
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
	return nil
}
