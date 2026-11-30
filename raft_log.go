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

// termAt returns the term at index, including the virtual entry at index 0.
// index must not exceed lastIndex().
func (l *raftLog) termAt(index Index) Term {
	if index == 0 {
		return 0
	}
	return l.entries[index-1].Term
}

// fromIndex returns a view of the suffix starting at index.
// index must be in [1, lastIndex()+1]; lastIndex()+1 yields an empty suffix.
func (l *raftLog) fromIndex(index Index) []Entry {
	return l.entries[index-1:]
}

// entriesFrom returns entries from index on, at most maxBytes of Data,
// but always at least one entry so replication cannot stall.
func (l *raftLog) entriesFrom(index Index, maxBytes int) []Entry {
	ents := l.fromIndex(index)
	size := 0
	for i, e := range ents {
		size += len(e.Data)
		if i > 0 && size > maxBytes {
			return ents[:i]
		}
	}
	return ents
}

// appendEntries preserves matching entries and replaces the first conflicting
// entry and its suffix. Entries must be ordered and contiguous, starting just
// after a prefix already verified by the caller. It returns the index of the first
// entry written, or 0 if the log already held them all.
func (l *raftLog) appendEntries(entries []Entry) Index {
	for i, entry := range entries {
		if entry.Index <= Index(len(l.entries)) {
			if l.entries[entry.Index-1].Term == entry.Term {
				continue
			}
			l.entries = l.entries[:entry.Index-1]
		}
		l.entries = append(l.entries, entries[i:]...)
		return entry.Index
	}
	return 0
}
