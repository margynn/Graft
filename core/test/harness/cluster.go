// Package harness provides a deterministic simulation harness for graft, driven only
// through its public API.
package harness

import (
	"errors"
	"fmt"
	"math/rand/v2"

	"github.com/margynn/graft/core"
)

// ErrCrashed is returned when an input targets a crashed node.
var ErrCrashed = errors.New("node is crashed")

// C simulates nodes over an in-memory network.
type C struct {
	// Cluster members.
	ids   []core.NodeID
	nodes map[core.NodeID]*member

	// Communication.
	inflight []core.Envelope
	delayed  []core.Envelope

	// Chaos testing.
	rng  *rand.Rand
	opts options

	// Invariants (see invariants.go).
	leaders   map[core.Term]core.NodeID // Election Safety: the leader of each term
	committed []core.Entry              // State Machine Safety: entries committed so far
	installs  int                       // count the snapshot install
}

type member struct {
	raft         *core.Node // nil: crashed
	commit       core.Index
	disk         disk
	snapshotting bool
	restoring    *core.Restore
}

// up reports whether the node is running.
func (m *member) up() bool { return m.raft != nil }

// disk define the persistent storage of a raft member.
type disk struct {
	state core.Persist
}

// New returns a cluster of a single node with id:1.
func New(opts ...Option) (*C, error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	if err := o.chaos.validate(); err != nil {
		return nil, err
	}
	c := &C{
		ids:       []core.NodeID{1},
		nodes:     make(map[core.NodeID]*member, 1),
		inflight:  nil,
		delayed:   nil,
		leaders:   make(map[core.Term]core.NodeID),
		committed: nil,
		rng:       rand.New(rand.NewPCG(o.seed, 0)), //nolint:gosec // Timing jitter, not security.
		opts:      o,
		installs:  0,
	}
	for _, id := range c.ids {
		state := core.Persist{
			Term:          0,
			VotedFor:      core.None,
			SnapshotIndex: 0,
			SnapshotTerm:  0,
			Entries:       nil,
			Config: core.Config{
				Voters:   c.ids,
				Learners: nil,
			},
		}
		node, err := core.NewNode(
			id,
			core.WithSeed(o.seed),
			core.WithMaxBytePerMsg(64),
			core.WithSnapshotThreshold(256),
			core.WithState(&state),
		)
		if err != nil {
			return nil, fmt.Errorf("node %d: %w", id, err)
		}
		c.nodes[id] = &member{
			raft:         node,
			commit:       0,
			snapshotting: false,
			restoring:    nil,
			disk:         disk{state: state},
		}
	}
	return c, nil
}

// live returns the running node id, or ErrCrashed.
func (c *C) live(id core.NodeID) (*member, error) {
	m := c.nodes[id]
	if !m.up() {
		return nil, fmt.Errorf("node %d: %w", id, ErrCrashed)
	}
	return m, nil
}

// IDs returns the node ids.
func (c *C) IDs() []core.NodeID { return c.ids }

// Leader returns the leader known by id, or ErrCrashed.
func (c *C) Leader(id core.NodeID) (core.NodeID, error) {
	m, err := c.live(id)
	if err != nil {
		return core.None, err
	}
	return m.raft.Status().Leader, nil
}

// Term returns the persisted term of id. It survives crashes.
func (c *C) Term(id core.NodeID) core.Term {
	return c.nodes[id].disk.state.Term
}

// CommittedCount returns the number of entries committed by the cluster.
func (c *C) CommittedCount() int {
	return len(c.committed)
}

// Leaders returns the running, non-isolated nodes that believe they are leader.
func (c *C) Leaders() []core.NodeID {
	var ls []core.NodeID
	for _, id := range c.ids {
		m := c.nodes[id]
		if m.up() && m.raft.Status().Role == core.RoleLeader {
			ls = append(ls, id)
		}
	}
	return ls
}

// Installs returns how many InstallSnapshot were sent.
func (c *C) Installs() int { return c.installs }

// Propose submits a random command to id and returns its result, or ErrCrashed.
func (c *C) Propose(id core.NodeID) (*core.Result, error) {
	if _, err := c.live(id); err != nil {
		return nil, nil //nolint:nilerr,nilnil // do not fail the harness
	}
	out, err := c.step(id, &core.Propose{ID: 0, Data: randomBytes(c.rng, 16)})
	if err != nil {
		return nil, err
	}
	res, err := checkProposal(out)
	if err != nil {
		return nil, fmt.Errorf("node %d, input *core.Propose: %w", id, err)
	}
	return res, nil
}

// Transfer asks leader from to hand leadership over to to, or returns ErrCrashed.
func (c *C) Transfer(from, to core.NodeID) error {
	if _, err := c.live(from); err != nil {
		return nil //nolint:nilerr // do not fail the harness
	}
	_, err := c.step(from, &core.TransferLeadership{To: to})
	return err
}

func (c *C) AddMember(id core.NodeID) (*core.Result, error) {
	leaders := c.Leaders()
	if len(leaders) == 0 {
		return nil, nil //nolint:nilnil // expected
	}
	if _, exists := c.nodes[id]; !exists {
		node, err := core.NewNode(
			id,
			core.WithSeed(c.rng.Uint64()),
			core.WithMaxBytePerMsg(64),
			core.WithSnapshotThreshold(256),
		)
		if err != nil {
			return nil, fmt.Errorf("node %d: %w", id, err)
		}
		c.ids = append(c.ids, id)
		c.nodes[id] = &member{
			raft:   node,
			commit: 0,
			disk: disk{
				state: core.Persist{
					Term:          0,
					VotedFor:      core.None,
					SnapshotIndex: 0,
					SnapshotTerm:  0,
					Entries:       nil,
					Config: core.Config{
						Voters:   nil,
						Learners: nil,
					},
				},
			},
			snapshotting: false,
			restoring:    nil,
		}
	}

	out, err := c.step(leaders[0], &core.AddMember{ID: 0, Node: id})
	if err != nil {
		return nil, err
	}
	return checkProposal(out)
}

func (c *C) RemoveMember(id core.NodeID) (*core.Result, error) {
	leaders := c.Leaders()
	if len(leaders) == 0 {
		return nil, nil //nolint:nilnil // expected
	}
	out, err := c.step(leaders[0], &core.RemoveMember{ID: 0, Node: id})
	if err != nil {
		return nil, err
	}
	return checkProposal(out)
}

func randomBytes(r *rand.Rand, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(r.Uint64()) //nolint:gosec // generator.
	}
	return b
}

// chance draws a fault with probability percent/100. A zero percent never draws, so a
// disabled fault does not consume randomness.
func (c *C) Chance(percent int) bool {
	return percent > 0 && c.rng.IntN(100) < percent
}
