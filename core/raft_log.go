package core

import (
	"slices"
)

// raftLog stores contiguous entries after a snapshot covering [1, snapshotIndex].
// snapshotIndex is a virtual entry with term snapshotTerm. Its zero value is an empty
// log, with a virtual entry at index 0, term 0.
type raftLog struct {
	snapshotIndex Index   // lastIncludedIndex
	snapshotTerm  Term    // lastIncludedTerm
	entries       []Entry // entries[0].Index == snapshotIndex+1
	written       Index   // lowest index written since the last takeWritten, 0 if none
}

// compact drops entries up to index, which becomes the virtual snapshot entry.
// index must be in (snapshotIndex, lastIndex()].
func (l *raftLog) compact(index Index) {
	term := l.termAt(index)
	l.entries = slices.Clone(l.entries[index-l.snapshotIndex:]) // old offset; frees memory
	l.snapshotIndex = index
	l.snapshotTerm = term
	if len(l.entries) > 0 {
		l.written = index + 1 // base segment must carry the whole tail
	} else {
		l.written = 0
	}
}

// install adopts a snapshot at index: keeps the suffix if the log holds index with
// term (§7), otherwise discards the whole log.
func (l *raftLog) install(index Index, term Term) {
	if index <= l.lastIndex() && l.termAt(index) == term {
		l.compact(index)
		return
	}
	l.entries = nil
	l.snapshotIndex = index
	l.snapshotTerm = term
	l.written = 0
}

func (l *raftLog) firstIndex() Index { return l.snapshotIndex + 1 }

func (l *raftLog) lastIndex() Index {
	return l.snapshotIndex + Index(len(l.entries))
}

func (l *raftLog) lastTerm() Term {
	if len(l.entries) == 0 {
		return l.snapshotTerm
	}
	return l.entries[len(l.entries)-1].Term
}

// termAt returns the term at index, including the virtual entry at snapshotIndex.
// index must be in [snapshotIndex, lastIndex()].
func (l *raftLog) termAt(index Index) Term {
	if index == l.snapshotIndex {
		return l.snapshotTerm
	}
	return l.entries[index-l.firstIndex()].Term
}

func (l *raftLog) matches(index Index, term Term) bool {
	if index < l.snapshotIndex {
		return true // compacted, so committed: identical on every node
	}
	return index <= l.lastIndex() && l.termAt(index) == term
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
	// Walk back to the first entry of the conflicting term, never below firstIndex:
	// matches always succeeds under snapshotIndex, so a conflict implies index >= firstIndex.
	t := l.termAt(index)
	for index > l.firstIndex() && l.termAt(index-1) == t {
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

// lastIndexOf returns the last index holding term, or 0 if term is absent. term must not
// be 0: index 0 is virtual and never returned. Scans from the end, where recent terms are,
// down to snapshotIndex: older terms are compacted.
func (l *raftLog) lastIndexOf(term Term) Index {
	for i := l.lastIndex(); i >= l.snapshotIndex && i > 0; i-- {
		if l.termAt(i) == term {
			return i
		}
	}
	return 0
}

// fromIndex returns a view of the suffix starting at index.
// index must be in [firstIndex(), lastIndex()+1]; lastIndex()+1 yields an empty suffix.
func (l *raftLog) fromIndex(index Index) []Entry {
	return l.entries[index-l.firstIndex():]
}

// between returns a copy of the entries in (lo, hi]. Both must be in [snapshotIndex, lastIndex()].
func (l *raftLog) between(lo, hi Index) []Entry {
	return slices.Clone(l.entries[lo-l.snapshotIndex : hi-l.snapshotIndex])
}

// entriesFrom returns entries from index on, at most maxBytes of Data,
// but always at least one entry so replication cannot stall.
func (l *raftLog) entriesFrom(index Index, maxBytes uint64) []Entry {
	ents := l.fromIndex(index)
	var size uint64 = 0
	for i, e := range ents {
		if ed, ok := e.Content.(EntryPropose); ok {
			size += uint64(len(ed.Data))
		}
		// Ensures at least 1 entry is send (progress the cluster)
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
		if entry.Index <= l.snapshotIndex {
			continue // compacted, so committed: already held
		}
		if entry.Index <= l.lastIndex() {
			if l.termAt(entry.Index) == entry.Term {
				continue
			}
			l.entries = l.entries[:entry.Index-l.firstIndex()]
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

func entrySize(e Entry) uint64 {
	size := uint64(32) // byte size of Entry{}
	if data, ok := e.Content.(EntryPropose); ok {
		size += uint64(len(data.Data))
	}
	return size
}

func (l *raftLog) size() uint64 {
	var size uint64
	for i := range l.entries {
		size += entrySize(l.entries[i])
	}
	return size
}

// compactIndex returns the highest index <= upTo that leaves up to trailingBytes
// of entries in (compactIndex, upTo].
func (l *raftLog) compactIndex(upTo Index, trailingBytes uint64) Index {
	var kept uint64
	idx := upTo
	for idx > l.snapshotIndex {
		s := entrySize(l.entries[idx-l.firstIndex()])
		if kept+s > trailingBytes {
			break
		}
		kept += s
		idx--
	}
	return idx
}
