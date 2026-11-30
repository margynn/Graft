package graft

import "slices"

// appendEntries applies m to the log and reports success (§5.3), with the index of the
// first entry written (0 if none). Rejects unordered or noncontiguous entries without
// changing the log or commit.
func (n *nodeState) appendEntries(m *AppendEntries) (Index, bool) {
	if !n.persistent.log.matches(m.PrevLogIndex, m.PrevLogTerm) {
		return 0, false
	}
	if !m.hasContiguousEntries() {
		return 0, false
	}
	from := n.persistent.log.appendEntries(m.Entries)

	// Leader Completeness (§5.4): a correct leader never conflicts with a committed entry.
	if from != 0 && from <= n.volatile.commitIndex {
		panic("graft: AppendEntries overwrote a committed entry")
	}

	// A partial RPC confirms only its covered prefix. It must neither commit
	// an unconfirmed suffix nor undo entries already known to be committed.
	indexLastNewEntry := m.PrevLogIndex + Index(len(m.Entries))
	n.volatile.commitIndex = max(
		n.volatile.commitIndex,
		min(m.LeaderCommit, indexLastNewEntry),
	)

	return from, true
}

// persistEntries returns the PersistEntries for a log written from index on, or nil if
// nothing was written (index 0).
func (n *nodeState) persistEntries(from Index) []Output {
	if from == 0 {
		return nil
	}
	return []Output{
		&PersistEntries{
			Entries: slices.Clone(n.persistent.log.fromIndex(from)),
		},
	}
}
