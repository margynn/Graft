package graft

// appendEntries applies m to the log and reports success (§5.3).
// Rejects unordered or noncontiguous entries without changing the log or commit.
func (n *nodeState) appendEntries(m *AppendEntries) bool {
	if !n.persistent.log.matches(m.PrevLogIndex, m.PrevLogTerm) {
		return false
	}
	if !m.hasContiguousEntries() {
		return false
	}
	n.persistent.log.appendEntries(m.Entries)

	// A partial RPC confirms only its covered prefix. It must neither commit
	// an unconfirmed suffix nor undo entries already known to be committed.
	indexLastNewEntry := m.PrevLogIndex + Index(len(m.Entries))
	n.volatile.commitIndex = max(
		n.volatile.commitIndex,
		min(m.LeaderCommit, indexLastNewEntry),
	)

	return true
}
