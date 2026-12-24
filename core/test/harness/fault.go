package harness

import (
	"errors"
	"fmt"

	"github.com/margynn/graft/core"
)

// ErrChaos is returned by manual crash control when chaos crashes are enabled.
var ErrChaos = errors.New("manual crash control conflicts with chaos crashes")

// Crash stops id: its volatile state (node, commit) is lost, its disk is kept. A crashed
// node neither ticks, sends nor receives until Restart. No-op if already crashed.
func (c *C) Crash(id core.NodeID) error {
	if err := c.manual(); err != nil {
		return err
	}
	c.crash(id)
	return nil
}

// Restart brings a crashed id back from its disk (term, vote, log), as after a reboot.
// No-op if id is not crashed. Fails if graft rejects the disk content.
func (c *C) Restart(id core.NodeID) error {
	if err := c.manual(); err != nil {
		return err
	}
	return c.restart(id)
}

// manual rejects manual crash control when chaos crashes or restarts nodes itself.
func (c *C) manual() error {
	if c.opts.chaos.Crash > 0 || c.opts.chaos.Restart > 0 {
		return ErrChaos
	}
	return nil
}

func (c *C) crash(id core.NodeID) {
	m := c.nodes[id]
	m.raft, m.commit = nil, 0
	m.snapshotting, m.restoring = false, nil
}

func (c *C) restart(id core.NodeID) error {
	m := c.nodes[id]
	if m.up() {
		return nil
	}
	s := m.disk.state
	s.Entries = s.Entries[s.SnapshotIndex:] // a real disk lost the compacted prefix
	node, err := core.NewNode(
		id,
		peers(c.ids, id),
		core.WithSeed(c.rng.Uint64()), // new timeouts on each boot, still deterministic
		core.WithState(s),
	)
	if err != nil {
		return fmt.Errorf("node %d restart: %w", id, err)
	}
	m.raft = node
	m.raft, m.commit = node, s.SnapshotIndex // the snapshot survives the crash
	return nil
}

// crashes lets chaos restart crashed nodes and crash running ones, once per tick.
func (c *C) crashes() error {
	for _, id := range c.ids {
		if !c.nodes[id].up() {
			if c.chance(c.opts.chaos.Restart) {
				if err := c.restart(id); err != nil {
					return err
				}
			}
			continue
		}
		if c.chance(c.opts.chaos.Crash) {
			c.crash(id)
		}
	}
	return nil
}
