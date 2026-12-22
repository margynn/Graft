package harness

import (
	"fmt"
	"slices"

	graft "github.com/margynn/graft/core"
)

// Ticks runs n rounds (see Tick), stopping at the first invariant violation.
func (c *C) Ticks(n int) error {
	for range n {
		if err := c.Tick(); err != nil {
			return err
		}
	}
	return nil
}

// Tick runs one round: chaos may crash or restart nodes, delayed messages may arrive,
// every running node advances one tick, then the network delivers this tick's messages,
// including the replies they trigger, until none is left. Messages held back by chaos
// wait for a later tick.
func (c *C) Tick() error {
	if err := c.crashes(); err != nil {
		return err
	}
	c.release()
	for _, id := range c.ids {
		if !c.nodes[id].up() {
			continue
		}
		if _, err := c.step(id, &graft.Tick{}); err != nil {
			return err
		}
		if c.chance(10) {
			if err := c.Compact(id); err != nil {
				return err
			}
		}
	}
	if err := c.deliver(); err != nil {
		return err
	}
	return c.checkLogMatching() // across nodes: once per tick, too costly per Step
}

// step feeds input to a running node, performs its outputs and returns the first
// invariant violation.
func (c *C) step(id graft.NodeID, input graft.Input) (out []graft.Output, err error) {
	defer func() {
		if err != nil {
			out, err = nil, fmt.Errorf("node %d, input %T: %w", id, input, err)
		}
	}()
	m := c.nodes[id]
	wasLeader := m.raft.Status().Role == graft.RoleLeader
	out = m.raft.Step(input)
	if err := c.apply(id, out); err != nil {
		return nil, err
	}
	return out, c.checkLeader(id, wasLeader)
}

// apply performs out in order on the node's disk and the network. Each output is
// checked first (see invariants.go), then applied.
func (c *C) apply(id graft.NodeID, out []graft.Output) error {
	if err := checkOrder(out); err != nil {
		return err
	}
	m := c.nodes[id]
	isLeader := m.raft.Status().Role == graft.RoleLeader
	for _, o := range out {
		switch e := o.(type) {
		case *graft.Persist:
			if err := c.persist(m, *e, isLeader); err != nil {
				return err
			}
		case *graft.Commit:
			if err := c.checkCommit(m, e.Index); err != nil {
				return err
			}
			if err := checkCommitEntries(m, e); err != nil {
				return err
			}
			m.commit = e.Index
		case *graft.Send:
			if err := checkSend(id, e); err != nil {
				return err
			}
			c.send(e)
		case *graft.ProposalResult:
			// returned to the caller
		}
	}
	return nil
}

// persist checks p against the disk, then writes it. Nil Entries: log unchanged;
// otherwise the log is overwritten from Entries[0].Index.
func (c *C) persist(m *member, p graft.Persist, isLeader bool) error {
	if err := checkState(m.disk.state, p); err != nil {
		return err
	}
	if p.SnapshotIndex < m.disk.state.SnapshotIndex {
		return fmt.Errorf(
			"snapshot decreases: %d -> %d",
			m.disk.state.SnapshotIndex,
			p.SnapshotIndex,
		)
	}
	m.disk.state.Term = p.Term
	m.disk.state.VotedFor = p.VotedFor
	if p.SnapshotIndex > m.disk.state.SnapshotIndex {
		return c.persistSnapshot(m, p)
	}
	if len(p.Entries) == 0 {
		return nil
	}
	next, err := checkEntries(m, p.Entries, isLeader)
	if err != nil {
		return err
	}
	m.disk.state.Entries = next
	return nil
}

// persistSnapshot checks a base Persist: the snapshot holds committed entries only, and
// no entry the node committed is lost. The disk keeps the full log (prefix from c.committed).
func (c *C) persistSnapshot(m *member, p graft.Persist) error {
	x := p.SnapshotIndex
	if x > graft.Index(len(c.committed)) || c.committed[x-1].Term != p.SnapshotTerm {
		return fmt.Errorf(
			"snapshot %d/%d not committed (committed %d)",
			x,
			p.SnapshotTerm,
			len(c.committed),
		)
	}
	next := slices.Concat(c.committed[:x], p.Entries)
	for i := range graft.Index(len(next)) {
		if err := checkLogEntry(next, i, p.Term); err != nil {
			return err
		}
	}
	if graft.Index(len(next)) < m.commit {
		return fmt.Errorf("snapshot %d drops committed entries (commit %d)", x, m.commit)
	}
	m.disk.state.SnapshotIndex, m.disk.state.SnapshotTerm = x, p.SnapshotTerm
	m.disk.state.Entries = next
	return nil
}
