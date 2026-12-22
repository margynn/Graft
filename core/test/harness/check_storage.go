package harness

import (
	"fmt"
	"slices"

	graft "github.com/margynn/graft/core"
)

// checkState checks a Persist against the previous one (Figure 2): currentTerm never
// decreases (§5.1), and votedFor changes within a term only from None (§5.2).
func checkState(old, next graft.Persist) error {
	if next.Term < old.Term {
		return fmt.Errorf("term decreases: %d -> %d", old.Term, next.Term)
	}
	if next.Term == old.Term && old.VotedFor != graft.None && next.VotedFor != old.VotedFor {
		return fmt.Errorf(
			"vote changed in term %d: %d -> %d",
			next.Term,
			old.VotedFor,
			next.VotedFor,
		)
	}
	return nil
}

// checkEntries checks entries overwriting node's log from entries[0].Index (io.go) and
// returns the new log: prefix on disk, no committed entry rewritten, a leader only appends
// (Leader Append-Only, Figure 3). Only new entries are checked (§5.3): the prefix was.
func checkEntries(node *member, entries []graft.Entry, isLeader bool) ([]graft.Entry, error) {
	log, term := node.disk.state.Entries, node.disk.state.Term
	from, last := entries[0].Index, graft.Index(len(log))
	switch {
	case from == 0 || from > last+1:
		return nil, fmt.Errorf("PersistEntries from %d, disk log ends at %d", from, last)
	case from <= node.commit:
		return nil, fmt.Errorf(
			"PersistEntries from %d rewrites committed entries (commit %d)",
			from,
			node.commit,
		)
	case isLeader && from != last+1:
		return nil, fmt.Errorf(
			"leader append-only: rewrites its log from %d, last index %d",
			from,
			last,
		)
	}
	next := slices.Concat(log[:from-1], entries)
	for i := from - 1; i < graft.Index(len(next)); i++ {
		if err := checkLogEntry(next, i, term); err != nil {
			return nil, err
		}
	}
	return next, nil
}

// checkLogEntry checks log[i] (§5.3): index i+1, term not below its predecessor's and not
// above the current term.
func checkLogEntry(log []graft.Entry, i graft.Index, term graft.Term) error {
	e := log[i]
	switch {
	case e.Index != i+1:
		return fmt.Errorf("log position %d holds index %d", i+1, e.Index)
	case i > 0 && e.Term < log[i-1].Term:
		return fmt.Errorf("log term decreases at index %d: %d < %d", e.Index, e.Term, log[i-1].Term)
	case e.Term > term:
		return fmt.Errorf("log index %d has term %d above current term %d", e.Index, e.Term, term)
	}
	return nil
}
