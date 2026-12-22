package harness

import (
	"fmt"
	"reflect"

	graft "github.com/margynn/graft/core"
)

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

// checkCommitEntries checks Commit.Entries is exactly the disk log in (from, Index]:
// from is the previous commit, or the snapshot when it skipped ahead (installed).
func checkCommitEntries(m *member, cm *graft.Commit) error {
	from := max(m.commit, m.disk.state.SnapshotIndex)
	want := m.disk.state.Entries[from:cm.Index]
	if len(cm.Entries) != len(want) {
		return fmt.Errorf(
			"commit %d: %d entries, want (%d, %d]",
			cm.Index,
			len(cm.Entries),
			from,
			cm.Index,
		)
	}
	for i := range want {
		if !sameEntry(cm.Entries[i], want[i]) {
			return fmt.Errorf("commit %d: entry %d differs from disk", cm.Index, want[i].Index)
		}
	}
	return nil
}

// checkLeader checks a node that is leader after its Step: it voted for itself, it is the
// only leader of its term (Election Safety) and, newly elected, it holds every committed
// entry (Leader Completeness).
func (c *C) checkLeader(id graft.NodeID, wasLeader bool) error {
	node := c.nodes[id]
	if node.raft.Status().Role != graft.RoleLeader {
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
		if e.Term >= term {
			continue
		}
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
	return a.Index == b.Index &&
		a.Term == b.Term &&
		reflect.DeepEqual(a.Content, b.Content)
}
