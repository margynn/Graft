package cluster

import (
	"errors"
	"fmt"
	"reflect"
	"slices"

	"github.com/margynn/graft"
)

// Invariants checked by C after every Step, so a violation is caught where it happens.
// References: Raft paper (Ongaro & Ousterhout, 2014) and graft's I/O contract (io.go).
//
//   - I/O contract (io.go): no Send before a Persist* of the same Step; Commit last.
//   - Persistent state (Figure 2, §5.1, §5.2): term never decreases; one vote per term.
//   - Log (§5.3): indices contiguous from 1, terms non-decreasing, never above the term.
//   - Leader Append-Only (Figure 3): a leader only appends to its own log.
//   - Commit (Figure 2): commitIndex only increases, never beyond the persisted log, and
//     a committed entry is never overwritten.
//   - State Machine Safety (Figure 3): one entry per committed index, across all nodes.
//   - Election Safety (Figure 3, §5.2): at most one leader per term.
//   - Leader Completeness (Figure 3, §5.4): a new leader holds every committed entry.
//   - Log Matching (Figure 3, §5.3): same index and term imply identical prefixes.
//   - Envelope: a node only sends from its own id.

// checkOrder checks the I/O contract within one Step (io.go): no Send before a Persist*
// (persist before send, Figure 2), Commit last (applied only once persisted), and at
// most one ProposalResult (one per Propose, see checkProposal).
func checkOrder(out []graft.Output) error {
	sent, proposals := false, 0
	for i, o := range out {
		switch o.(type) {
		case *graft.Persist:
			if sent {
				return fmt.Errorf("output %d: %T after a Send", i, o)
			}
		case *graft.Send:
			sent = true
		case *graft.Commit:
			if i != len(out)-1 {
				return fmt.Errorf("output %d: Commit not last of %d", i, len(out))
			}
		case *graft.ProposalResult:
			proposals++
			if proposals > 1 {
				return fmt.Errorf("output %d: several ProposalResult", i)
			}
		}
	}
	return nil
}

// checkProposal checks the outputs of a Propose: exactly one ProposalResult, anywhere
// (checkOrder already rejects more than one), and returns it.
func checkProposal(out []graft.Output) (*graft.ProposalResult, error) {
	for _, o := range out {
		if r, ok := o.(*graft.ProposalResult); ok {
			return r, nil
		}
	}
	return nil, errors.New("no ProposalResult for a Propose")
}

// checkState checks a PersistState against the previous one (Figure 2): currentTerm
// never decreases (§5.1), and votedFor changes within a term only from None (§5.2: one
// vote per term, which guarantees one leader per term).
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

// checkEntries checks a PersistEntries before it overwrites node's log from
// entries[0].Index (io.go): non-empty, its prefix already on disk, no committed entry
// rewritten, a leader only appending (Leader Append-Only, Figure 3), and a valid log.
func checkEntries(node *member, entries []graft.Entry, isLeader bool) error {
	if len(entries) == 0 {
		return fmt.Errorf("empty PersistEntries")
	}
	from, last := entries[0].Index, graft.Index(len(node.disk.state.Entries))
	if from == 0 || from > last+1 {
		return fmt.Errorf("PersistEntries from %d, disk log ends at %d", from, last)
	}
	if from <= node.commit {
		return fmt.Errorf(
			"PersistEntries from %d rewrites committed entries (commit %d)",
			from,
			node.commit,
		)
	}
	if isLeader && from != last+1 {
		return fmt.Errorf(
			"leader append-only: leader rewrites its log from %d, last index %d",
			from,
			last,
		)
	}
	return checkLog(slices.Concat(node.disk.state.Entries[:from-1], entries), node.disk.state.Term)
}

// checkLog checks a whole persisted log (§5.3): indices 1..n, terms non-decreasing (a
// leader appends entries of its own term, terms only grow) and never above the node's
// current term.
func checkLog(log []graft.Entry, term graft.Term) error {
	for i, e := range log {
		if e.Index != graft.Index(i+1) {
			return fmt.Errorf("log position %d holds index %d", i+1, e.Index)
		}
		if i > 0 && e.Term < log[i-1].Term {
			return fmt.Errorf(
				"log term decreases at index %d: %d < %d",
				e.Index,
				e.Term,
				log[i-1].Term,
			)
		}
		if e.Term > term {
			return fmt.Errorf(
				"log index %d has term %d above current term %d",
				e.Index,
				e.Term,
				term,
			)
		}
	}
	return nil
}

// checkCommit checks a Commit (Figure 2): commitIndex only increases (Commit is emitted
// only when it advances) and stays within the persisted log. Then State Machine Safety
// (Figure 3): every newly committed entry matches the one already committed at the same
// index, by any node.
func (c *C) checkCommit(node *member, index graft.Index) error {
	if index <= node.commit {
		return fmt.Errorf("commit does not advance: %d -> %d", node.commit, index)
	}
	if index > graft.Index(len(node.disk.state.Entries)) {
		return fmt.Errorf("commit %d beyond disk log end %d", index, len(node.disk.state.Entries))
	}
	for i := node.commit + 1; i <= index; i++ {
		e := node.disk.state.Entries[i-1]
		if i > graft.Index(len(c.committed)) {
			c.committed = append(c.committed, e) // first commit of this index
			continue
		}
		if !sameEntry(c.committed[i-1], e) {
			return fmt.Errorf("state machine safety: index %d committed as %+v, now %+v",
				i, c.committed[i-1], e)
		}
	}
	return nil
}

// checkSend checks a Send: the node builds the Envelope, so From is always its own id.
func checkSend(id graft.NodeID, s *graft.Send) error {
	if s.From != id {
		return fmt.Errorf("send from %d by node %d", s.From, id)
	}
	return nil
}

// checkLeader checks a node that is leader after its Step: it voted for itself, it is the
// only leader of its term (Election Safety) and, newly elected, it holds every committed
// entry (Leader Completeness).
func (c *C) checkLeader(id graft.NodeID, wasLeader bool) error {
	node := c.nodes[id]
	if node.raft.Role() != graft.RoleLeader {
		return nil
	}
	term := node.disk.state.Term
	if node.disk.state.VotedFor != id {
		return fmt.Errorf("leader of term %d voted for %d", term, node.disk.state.VotedFor)
	}
	if l, ok := c.leaders[term]; ok && l != id {
		return fmt.Errorf("election safety: two leaders in term %d: %d and %d", term, l, id)
	}
	c.leaders[term] = id
	if wasLeader {
		return nil
	}
	for i, e := range c.committed {
		if i >= len(node.disk.state.Entries) || !sameEntry(node.disk.state.Entries[i], e) {
			return fmt.Errorf(
				"leader completeness: leader of term %d misses committed %+v",
				term,
				e,
			)
		}
	}
	return nil
}

// checkLogMatching checks Log Matching (Figure 3) on every pair of persisted logs: if
// both hold an entry with the same index and term, they are identical up to it.
func (c *C) checkLogMatching() error {
	for i, a := range c.ids {
		for _, b := range c.ids[i+1:] {
			la, lb := c.nodes[a].disk.state.Entries, c.nodes[b].disk.state.Entries
			// Highest index where both terms match; everything before must be identical.
			k := min(len(la), len(lb))
			for k > 0 && la[k-1].Term != lb[k-1].Term {
				k--
			}
			for j := range k {
				if !sameEntry(la[j], lb[j]) {
					return fmt.Errorf(
						"log matching: nodes %d and %d match at index %d but differ at %d",
						a,
						b,
						k,
						j+1,
					)
				}
			}
		}
	}
	return nil
}

func sameEntry(a, b graft.Entry) bool {
	return a.Index == b.Index && a.Term == b.Term && reflect.DeepEqual(a.Content, b.Content)
}
