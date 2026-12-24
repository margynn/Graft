package core

// replyingLeader returns the leader state if a response from a known peer belongs to
// our current leadership, and records the peer as active (CheckQuorum).
func (n *nodeState) replyingLeader(from NodeID, term Term) (*leader, bool) {
	l, ok := n.role.(*leader)
	if !ok || term != n.persistent.currentTerm {
		return nil, false // no longer leader, or late reply to an older leadership
	}
	if !n.peers.contains(from) {
		return nil, false
	}
	l.recentActive[from] = struct{}{}
	return l, true
}

// confirm records that from holds our log up to index. It ignores an index past our
// log rather than crash on a bad peer.
func (n *nodeState) confirm(l *leader, from NodeID, index Index) {
	// Ignore an invalid acknowledgement from a peer rather than crashing
	// the leader: a response cannot confirm entries absent from our log.
	if index > n.persistent.log.lastIndex() {
		return
	}
	l.acknowledge(from, index)
}

// maybeSnapshot asks for a Snapshot once the log exceeds the threshold, one at a time.
// Called only when the commit advances: a failing or lagging caller is asked again at
// the next commit, not at every Step.
func (n *nodeState) maybeSnapshot() []Output {
	if n.snapshotBytes == 0 ||
		n.volatile.isSnapshotting ||
		n.persistent.log.size() <= n.snapshotBytes {
		return nil
	}
	n.volatile.isSnapshotting = true
	return []Output{&Snapshot{}}
}

// onSnapshotted ends the Snapshot in flight and, on success, compacts the log up to the
// snapshot.
func (n *nodeState) onSnapshotted(m *Snapshotted) []Output {
	n.volatile.isSnapshotting = false
	if !m.Success {
		return nil // asked again at the next commit
	}
	if m.Index <= n.persistent.log.snapshotIndex {
		return nil // already compacted past it
	}
	if m.Index > n.volatile.commitIndex {
		return nil // safety: cannot compact uncommitted
	}
	idx := n.persistent.log.compactIndex(m.Index, n.snapshotBytes/4)
	if idx <= n.persistent.log.snapshotIndex {
		return nil
	}
	n.persistent.log.compact(idx)
	return nil
}

func (n *nodeState) onInstallSnapshot(from NodeID, m *InstallSnapshot) []Output {
	// 1. Leader: reject a stale one, otherwise follow it (§5.2).
	if m.Term < n.persistent.currentTerm {
		return []Output{
			n.send(from,
				&InstallSnapshotResponse{
					Term:              n.persistent.currentTerm,
					LastIncludedIndex: 0,
				}),
		}
	}
	n.becomeFollower(m.Term, from)

	// 2. Already hold it (committed prefix): answer now.
	if m.LastIncludedIndex <= n.volatile.commitIndex {
		return []Output{n.send(from, &InstallSnapshotResponse{
			Term:              n.persistent.currentTerm,
			LastIncludedIndex: m.LastIncludedIndex,
		})}
	}

	// 3. Already restoring: finish it first, whatever the leader now offers.
	if n.volatile.isRestoring {
		return nil
	}

	// 4. Ask the caller to restore it. Log, commit and answer wait for Restored.
	n.volatile.isRestoring = true
	n.volatile.restoringTerm = m.LastIncludedTerm
	return []Output{&Restore{From: from, Index: m.LastIncludedIndex}}
}

func (n *nodeState) onInstallSnapshotResponse(from NodeID, m *InstallSnapshotResponse) []Output {
	l, ok := n.replyingLeader(from, m.Term)
	if !ok {
		return nil
	}
	n.confirm(l, from, m.LastIncludedIndex)
	return []Output{n.sendAppendEntries(from, l.nextIndex[from])}
}

// onRestored completes an InstallSnapshot once the caller restored the state machine:
// only then does the log adopt the snapshot and the leader hear about it.
func (n *nodeState) onRestored(m *Restored) []Output {
	if !n.volatile.isRestoring {
		return nil // never asked
	}
	n.volatile.isRestoring = false
	if !m.Success {
		return nil // the leader resends InstallSnapshot
	}
	if m.Index > n.volatile.commitIndex { // else: caught up by AppendEntries meanwhile
		n.persistent.log.install(m.Index, n.volatile.restoringTerm)
		n.volatile.commitIndex = m.Index
	}
	if n.lead == None {
		return nil // no leader to answer: the next one catches us up
	}
	return []Output{n.send(n.lead, &InstallSnapshotResponse{
		Term:              n.persistent.currentTerm,
		LastIncludedIndex: m.Index,
	})}
}
