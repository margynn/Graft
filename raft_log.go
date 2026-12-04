package graft

import "slices"

// raftLog stores contiguous entries with Raft indices starting at 1.
// Its zero value is an empty log, with a virtual entry at index 0, term 0.
type raftLog struct {
	entries []Entry
	written Index // lowest index written since the last takeWritten, 0 if none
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

// conflictHint is the follower side of fast backoff (§5.3, end of section). After a
// failed matches(index, term), it tells the leader where to retry, so the leader skips a
// whole term per round trip instead of a single entry. Call only when !matches.
//
// The follower cannot know its last valid index: validity depends on the leader's log.
// It only describes its own log, as (ConflictIndex, ConflictTerm):
//   - log too short (no entry at index): (lastIndex+1, 0). Everything after our last
//     entry is missing, so retry right after it.
//   - entry at index has another term T: (first index of T, T). Our whole term T is
//     suspect: the leader either holds T too (see retryIndex) or skips it entirely.
//
// ConflictIndex is always the next nextIndex to try, and is >= 1.
func (l *raftLog) conflictHint(index Index) (Index, Term) {
	if index > l.lastIndex() {
		return l.lastIndex() + 1, 0
	}
	// Walk back to the first entry of the conflicting term. Index 0 (term 0) is never
	// reached: matches(0, 0) always succeeds, so a conflict implies index >= 1.
	t := l.termAt(index)
	for index > 1 && l.termAt(index-1) == t {
		index--
	}
	return index, t
}

// retryIndex is the leader side of fast backoff: it turns a follower's conflictHint into
// the nextIndex to retry. The result is not bounded; leader.backoff clamps it.
//
// Log Matching (§5.3): same index and term imply identical logs up to that index. So if
// the leader also holds conflictTerm, both logs agree up to the leader's last entry of
// that term, and the leader retries right after it, without resending shared entries.
// Otherwise the follower's whole term is wrong and the leader retries at its start.
func (l *raftLog) retryIndex(conflictIndex Index, conflictTerm Term) Index {
	if conflictTerm == 0 {
		return conflictIndex // follower log too short: retry right after its last entry
	}
	if last := l.lastIndexOf(conflictTerm); last != 0 {
		return last + 1 // both hold conflictTerm: retry after our last entry of it
	}
	return conflictIndex // we never had conflictTerm: skip the follower's whole term
}

// termAt returns the term at index, including the virtual entry at index 0.
// index must not exceed lastIndex().
func (l *raftLog) termAt(index Index) Term {
	if index == 0 {
		return 0
	}
	return l.entries[index-1].Term
}

// lastIndexOf returns the last index holding term, or 0 if term is absent. term must not
// be 0: index 0 is virtual and never returned. Scans from the end, where recent terms are.
func (l *raftLog) lastIndexOf(term Term) Index {
	for i := l.lastIndex(); i > 0; i-- {
		if l.termAt(i) == term {
			return i
		}
	}
	return 0
}

// fromIndex returns a view of the suffix starting at index.
// index must be in [1, lastIndex()+1]; lastIndex()+1 yields an empty suffix.
func (l *raftLog) fromIndex(index Index) []Entry {
	return l.entries[index-1:]
}

// between returns a copy of the entries in (lo, hi]. Both must be in [0, lastIndex()].
func (l *raftLog) between(lo, hi Index) []Entry {
	return slices.Clone(l.entries[lo:hi])
}

// entriesFrom returns entries from index on, at most maxBytes of Data,
// but always at least one entry so replication cannot stall.
func (l *raftLog) entriesFrom(index Index, maxBytes int) []Entry {
	ents := l.fromIndex(index)
	size := 0
	for i, e := range ents {
		if ed, ok := e.Content.(EntryPropose); ok {
			size += len(ed.Data)
		}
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
	for _, e := range entries {
		if e.Content == nil {
			panic("graft: entry without content")
		}
	}
	for i, entry := range entries {
		if entry.Index <= Index(len(l.entries)) {
			if l.entries[entry.Index-1].Term == entry.Term {
				continue
			}
			l.entries = l.entries[:entry.Index-1]
		}
		l.entries = append(l.entries, entries[i:]...)
		if l.written == 0 || entry.Index < l.written {
			l.written = entry.Index
		}
		return entry.Index
	}
	return 0
}

// takeWritten returns a copy of the entries written since the last call (nil if none)
// and resets the tracking.
func (l *raftLog) takeWritten() []Entry {
	if l.written == 0 {
		return nil
	}
	entries := slices.Clone(l.fromIndex(l.written))
	l.written = 0
	return entries
}
