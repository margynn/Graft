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

	if m.LeaderCommit > n.volatile.commitIndex {
		indexLastNewEntry := m.PrevLogIndex + Index(len(m.Entries))
		n.volatile.commitIndex = min(m.LeaderCommit, indexLastNewEntry)
	}

	return true
}
