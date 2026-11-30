package graft

import "slices"

// appendEntries applies m to the log (§5.3). It returns the index of the first entry
// written (0 if none) and the response to send back:
//   - log mismatch at PrevLogIndex: rejected, with a conflict hint (see conflictHint).
//   - unordered or noncontiguous entries: rejected without hint; log and commit unchanged.
//   - otherwise: accepted, MatchIndex covering exactly the entries of m.
func (n *nodeState) appendEntries(m *AppendEntries) (written Index, resp AppendEntriesResponse) {
	if !n.persistent.log.matches(m.PrevLogIndex, m.PrevLogTerm) {
		conflictingIndex, conflictingTerm := n.persistent.log.conflictHint(m.PrevLogIndex)
		return 0, AppendEntriesResponse{
			Term:          n.persistent.currentTerm,
			Success:       false,
			ConflictTerm:  conflictingTerm,
			ConflictIndex: conflictingIndex,
		}
	}

	// Only a buggy leader sends this: reject rather than corrupt the log. No hint, so the
	// leader falls back to its confirmed prefix.
	if !m.hasContiguousEntries() {
		return 0, AppendEntriesResponse{
			Term:    n.persistent.currentTerm,
			Success: false,
		}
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

	return from, AppendEntriesResponse{
		Term:       n.persistent.currentTerm,
		Success:    true,
		MatchIndex: m.PrevLogIndex + Index(len(m.Entries)),
	}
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
