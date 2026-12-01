package graft

// heartbeat sends AppendEntries to every peer, replicating missing entries and
// asserting leadership (§5.2, §5.3).
func (n *nodeState) heartbeat() []Output {
	l, ok := n.role.(*leader)
	if !ok {
		return nil // no longer leader
	}
	out := make([]Output, 0, n.peers.len())
	for _, p := range n.peers.all() {
		out = append(out, n.sendAppendEntries(p, l.nextIndex[p]))
	}
	return out
}

// sendAppendEntries builds a replication request starting at next for one peer.
func (n *nodeState) sendAppendEntries(to NodeID, next Index) Output {
	if next == 0 || next > n.persistent.log.lastIndex()+1 {
		panic("graft: follower nextIndex out of bounds")
	}
	prev := next - 1
	message := AppendEntries{
		Entries:      n.persistent.log.entriesFrom(next, MaxBytesPerMsg),
		Term:         n.persistent.currentTerm,
		PrevLogIndex: prev,
		PrevLogTerm:  n.persistent.log.termAt(prev),
		LeaderCommit: n.volatile.commitIndex,
	}
	if !message.hasContiguousEntries() {
		panic("graft: leader has non contiguous log entries")
	}
	return n.send(to, &message)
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
	written, resp := n.appendEntries(m)

	// 2. Log: consistency check, append, commit. New entries are persisted before the reply.
	return append(
		n.persistEntries(written),
		n.send(from, &resp),
	)
}

// onAppendEntriesResponse advances replication and commit progress. Any response
// from a peer in the current term counts for CheckQuorum, including a rejection.
func (n *nodeState) onAppendEntriesResponse(from NodeID, m *AppendEntriesResponse) []Output {
	l, ok := n.role.(*leader)
	if !ok || m.Term != n.persistent.currentTerm {
		return nil // no longer leader, or late reply to an older leadership
	}
	_, known := l.nextIndex[from]
	if !known {
		return nil
	}
	l.recentActive[from] = struct{}{}

	var out []Output
	if m.Success {
		// Ignore an invalid acknowledgement from a peer rather than crashing
		// the leader: a response cannot confirm entries absent from our log.
		if m.MatchIndex > n.persistent.log.lastIndex() {
			return nil
		}
		l.acknowledge(from, m.MatchIndex)
		// Retry transfer when matchIndex equals lastIndex
		if from == l.transferee {
			out = append(out, n.maybeSendTimeoutNow(l)...)
		}
	} else {
		// Fast backoff: the leader turns the follower's hint into a retry index using its
		// own log (retryIndex), then backoff clamps it to safe bounds. A rejection
		// without hint (ConflictIndex 0) falls back to just after the confirmed prefix.
		retry := n.persistent.log.retryIndex(m.ConflictIndex, m.ConflictTerm)
		if l.backoff(from, retry) {
			// Retry only after a real backoff, avoiding a rejection loop at the
			// lower bound. Delayed rejections may cause redundant retransmission.
			out = append(out, n.sendAppendEntries(from, l.nextIndex[from]))
		}
	}

	n.advanceCommit()
	return out
}

// advanceCommit commits the highest eligible index replicated on a majority.
func (n *nodeState) advanceCommit() {
	l, ok := n.role.(*leader)
	if !ok {
		return
	}
	for index := n.persistent.log.lastIndex(); index > n.volatile.commitIndex; index-- {
		// Only a current-term entry can be committed by counting replicas: an older one on a
		// majority can still be overwritten by a leader with a later last term (§5.4.2,
		// Figure 8). Committing a current-term entry also commits its entire prefix.
		if n.persistent.log.termAt(index) != n.persistent.currentTerm {
			continue
		}
		count := 1 // The leader itself holds every entry in its log.
		for _, peer := range n.peers.all() {
			if l.matchIndex[peer] >= index {
				count++
			}
		}
		if count >= n.quorum() {
			n.volatile.commitIndex = index
			break // Descending traversal found the highest eligible index.
		}
	}
}
