package core

// heartbeat sends AppendEntries to every peer, replicating missing entries and
// asserting leadership (§5.2, §5.3).
func (n *nodeState) heartbeat() []Output {
	l, ok := n.role.(*leader)
	if !ok {
		return nil // no longer leader
	}
	out := make([]Output, 0, n.members.len())
	for p := range n.members.all() {
		if p == n.id {
			continue
		}
		out = append(out, n.sendAppendEntries(p, l.nextIndex[p], l.readSeq))
	}
	return out
}

// sendAppendEntries builds a replication request starting at next for one peer.
func (n *nodeState) sendAppendEntries(to NodeID, next Index, readSeq uint64) Output {
	if next == 0 || next > n.persistent.log.lastIndex()+1 {
		panic("graft: follower nextIndex out of bounds")
	}
	if next <= n.persistent.log.snapshotIndex { // entry next is compacted
		return n.send(to, &InstallSnapshot{
			Term:              n.persistent.currentTerm,
			LeaderID:          n.id,
			LastIncludedIndex: n.persistent.log.snapshotIndex,
			LastIncludedTerm:  n.persistent.log.snapshotTerm,
			Config:            n.persistent.config,
		})
	}
	prev := next - 1
	message := AppendEntries{
		Entries:      n.persistent.log.entriesFrom(next, n.maxBytePerMsg),
		ReadSeq:      readSeq,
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
				Term:          n.persistent.currentTerm,
				Success:       false,
				ReadSeq:       0,
				MatchIndex:    0,
				ConflictTerm:  0,
				ConflictIndex: 0,
			}),
		}
	}
	// Same term as ours (onReceive already stepped down on higher terms): the sender is
	// the legitimate leader. Candidates give up; everyone records it and resets the timer.
	n.becomeFollower(m.Term, from)

	// 2. Log: consistency check, append, commit.
	resp := n.appendEntries(m)
	return []Output{n.send(from, &resp)}
}

// onAppendEntriesResponse advances replication and commit progress. Any response
// from a peer in the current term counts for CheckQuorum, including a rejection.
func (n *nodeState) onAppendEntriesResponse(from NodeID, m *AppendEntriesResponse) []Output {
	l, ok := n.replyingLeader(from, m.Term)
	if !ok {
		return nil
	}

	out := n.ackReads(l, from, m.ReadSeq)

	if m.Success {
		n.confirm(l, from, m.MatchIndex)
		if from == l.transferee { // Retry transfer when matchIndex equals lastIndex
			return append(out, n.maybeSendTimeoutNow(l)...)
		}
		return out
	}

	// Fast backoff: the leader turns the follower's hint into a retry index using its
	// own log (retryIndex), then backoff clamps it to safe bounds. A rejection
	// without hint (ConflictIndex 0) falls back to just after the confirmed prefix.
	retry := n.persistent.log.retryIndex(m.ConflictIndex, m.ConflictTerm)
	if l.backoff(from, retry) {
		// Retry only after a real backoff, avoiding a rejection loop at the
		// lower bound. Delayed rejections may cause redundant retransmission.
		out = append(out, n.sendAppendEntries(from, l.nextIndex[from], l.readSeq))
	}
	return out
}

func (n *nodeState) maybePromoteLearner(l *leader, from NodeID) {
	if !n.members.learners.contains(from) ||
		l.transferee != None ||
		l.matchIndex[from] < n.volatile.commitIndex ||
		n.hasPendingConfig() {
		return
	}
	next := newMembership(n.members.toConfig())
	if !next.promoteLearner(from) {
		return
	}
	n.persistent.log.appendEntries([]Entry{{
		Content: EntryConfig{Config: next.toConfig()},
		Term:    n.persistent.currentTerm,
		Index:   n.persistent.log.lastIndex() + 1,
	}})
	n.members = next
}
