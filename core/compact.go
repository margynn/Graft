package core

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
	n.persistent.log.compact(m.Index)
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
	if n.volatile.restoring != nil {
		return nil
	}

	// 4. Ask the caller to restore it. Log, commit and answer wait for Restored.
	n.volatile.restoring = m
	return []Output{&Restore{From: from, Index: m.LastIncludedIndex}}
}

func (n *nodeState) onInstallSnapshotResponse(from NodeID, m *InstallSnapshotResponse) []Output {
	l, ok := n.replyingLeader(from, m.Term)
	if !ok {
		return nil
	}
	n.confirm(l, from, m.LastIncludedIndex)
	return []Output{n.sendAppendEntries(from, l.nextIndex[from], 0)}
}

// onRestored completes an InstallSnapshot once the caller restored the state machine:
// only then does the log adopt the snapshot and the leader hear about it.
func (n *nodeState) onRestored(m *Restored) []Output {
	snap := n.volatile.restoring
	if snap == nil {
		return nil // never asked
	}
	n.volatile.restoring = nil
	if !m.Success {
		return nil // the leader resends InstallSnapshot
	}
	if m.Index > n.volatile.commitIndex { // else: caught up by AppendEntries meanwhile
		n.persistent.log.install(m.Index, snap.LastIncludedTerm)
		// EntryConfig entries up to snapshotIndex were compacted: adopt the snapshot's Config.
		n.members = newMembership(snap.Config)
		n.persistent.config = snap.Config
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
