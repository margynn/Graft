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

func (n *nodeState) onCompact(index Index) []Output {
	if index <= n.persistent.log.snapshotIndex {
		return nil // noop
	}
	if index > n.volatile.commitIndex {
		return nil // safety: cannot compact uncommitted
	}
	n.persistent.log.compact(index)
	return nil //[]Output{&Restore{Index: index}}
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

	// 2. Log: adopt the snapshot unless we already hold it (committed prefix).
	if m.LastIncludedIndex > n.volatile.commitIndex {
		n.persistent.log.install(m.LastIncludedIndex, m.LastIncludedTerm)
		n.volatile.commitIndex = m.LastIncludedIndex
	}
	return []Output{n.send(from, &InstallSnapshotResponse{
		Term:              n.persistent.currentTerm,
		LastIncludedIndex: m.LastIncludedIndex,
	})}
}

func (n *nodeState) onInstallSnapshotResponse(from NodeID, m *InstallSnapshotResponse) []Output {
	l, ok := n.replyingLeader(from, m.Term)
	if !ok {
		return nil
	}
	n.confirm(l, from, m.LastIncludedIndex)
	return []Output{n.sendAppendEntries(from, l.nextIndex[from])}
}
