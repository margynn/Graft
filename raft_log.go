package graft

// raftLog stores contiguous entries with Raft indices starting at 1.
// Its zero value is an empty log, with a virtual entry at index 0, term 0.
type raftLog struct {
	entries []Entry
}

func (l *raftLog) lastIndex() Index {
	if len(l.entries) == 0 {
		return 0
	}
	return l.entries[len(l.entries)-1].Index
}

func (l *raftLog) lastTerm() Term {
	if len(l.entries) == 0 {
		return 0
	}
	return l.entries[len(l.entries)-1].Term
}

func (l *raftLog) matches(index Index, term Term) bool {
	if index == 0 {
		return term == 0
	}
	return index <= Index(len(l.entries)) && l.entries[index-1].Term == term
}

// appendEntries preserves matching entries and replaces the first conflicting
// entry and its suffix. Entries must be ordered and contiguous, starting just
// after a prefix already verified by the caller.
func (l *raftLog) appendEntries(entries []Entry) {
	for i, entry := range entries {
		if entry.Index <= Index(len(l.entries)) {
			if l.entries[entry.Index-1].Term == entry.Term {
				continue
			}
			l.entries = l.entries[:entry.Index-1]
		}
		l.entries = append(l.entries, entries[i:]...)
		return
	}
}
