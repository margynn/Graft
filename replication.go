package graft

// appendEntries applies m to the log and reports success (§5.3).
// Not implemented yet: only accepts an empty log with no new entries.
func (n *nodeState) appendEntries(m *AppendEntries) bool {
	return m.PrevLogIndex == 0 && len(m.Entries) == 0
}
