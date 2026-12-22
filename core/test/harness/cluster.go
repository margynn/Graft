// Package harness provides a deterministic simulation harness for graft, driven only
// through its public API.
package harness

import (
	"errors"
	"fmt"
	"math/rand/v2"

	graft "github.com/margynn/graft/core"
)

// ErrCrashed is returned when an input targets a crashed node.
var ErrCrashed = errors.New("node is crashed")

// C simulates nodes over an in-memory network.
type C struct {
	// Cluster members.
	ids   []graft.NodeID
	nodes map[graft.NodeID]*member

	// Communication.
	inflight []graft.Envelope
	delayed  []graft.Envelope

	// Chaos testing.
	rng  *rand.Rand
	opts options

	// Invariants (see invariants.go).
	leaders   map[graft.Term]graft.NodeID // Election Safety: the leader of each term
	committed []graft.Entry               // State Machine Safety: entries committed so far
	installs  int                         // count the snapshot install
}

type member struct {
	raft   *graft.Node // nil: crashed
	commit graft.Index
	disk   disk
}

// up reports whether the node is running.
func (m *member) up() bool { return m.raft != nil }

// disk define the persistent storage of a raft member.
type disk struct {
	state graft.Persist
}

// New returns a cluster of n nodes with ids 1..n, all followers at term 0.
func New(n int, opts ...Option) (*C, error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	if err := o.chaos.validate(); err != nil {
		return nil, err
	}
	c := &C{
		ids:       makeIDs(n),
		nodes:     make(map[graft.NodeID]*member, n),
		inflight:  nil,
		delayed:   nil,
		leaders:   make(map[graft.Term]graft.NodeID),
		committed: nil,
		rng:       rand.New(rand.NewPCG(o.seed, 0)), //nolint:gosec // Timing jitter, not security.
		opts:      o,
		installs:  0,
	}
	for _, id := range c.ids {
		node, err := graft.NewNode(
			id,
			peers(c.ids, id),
			graft.WithSeed(o.seed),
			graft.WithMaxBytePerMsg(64),
		)
		if err != nil {
			return nil, fmt.Errorf("node %d: %w", id, err)
		}
		c.nodes[id] = &member{
			raft:   node,
			commit: 0,
			disk: disk{
				state: graft.Persist{
					Term:          0,
					VotedFor:      graft.None,
					SnapshotIndex: 0,
					SnapshotTerm:  0,
					Entries:       nil,
				},
			},
		}
	}
	return c, nil
}

func makeIDs(n int) []graft.NodeID {
	ids := make([]graft.NodeID, n)
	for i := range ids {
		ids[i] = graft.NodeID(i + 1)
	}
	return ids
}

func peers(ids []graft.NodeID, id graft.NodeID) []graft.NodeID {
	peers := make([]graft.NodeID, 0, len(ids)-1)
	for _, peer := range ids {
		if peer != id {
			peers = append(peers, peer)
		}
	}
	return peers
}

// live returns the running node id, or ErrCrashed.
func (c *C) live(id graft.NodeID) (*member, error) {
	m := c.nodes[id]
	if !m.up() {
		return nil, fmt.Errorf("node %d: %w", id, ErrCrashed)
	}
	return m, nil
}

// IDs returns the node ids.
func (c *C) IDs() []graft.NodeID { return c.ids }

// Role returns the role of id, or ErrCrashed.
func (c *C) Role(id graft.NodeID) (graft.Role, error) {
	m, err := c.live(id)
	if err != nil {
		return 0, err
	}
	return m.raft.Status().Role, nil
}

// Leader returns the leader known by id, or ErrCrashed.
func (c *C) Leader(id graft.NodeID) (graft.NodeID, error) {
	m, err := c.live(id)
	if err != nil {
		return graft.None, err
	}
	return m.raft.Status().Leader, nil
}

// Term returns the persisted term of id. It survives crashes.
func (c *C) Term(id graft.NodeID) graft.Term { return c.nodes[id].disk.state.Term }

// Commit returns the commit index of id; 0 while crashed.
func (c *C) Commit(id graft.NodeID) graft.Index { return c.nodes[id].commit }

// CommittedCount returns the number of entries committed by the cluster.
func (c *C) CommittedCount() int { return len(c.committed) }

// Leaders returns the running, non-isolated nodes that believe they are leader.
func (c *C) Leaders() []graft.NodeID {
	var ls []graft.NodeID
	for _, id := range c.ids {
		m := c.nodes[id]
		if m.up() && m.raft.Status().Role == graft.RoleLeader {
			ls = append(ls, id)
		}
	}
	return ls
}

// Installs returns how many InstallSnapshot were sent.
func (c *C) Installs() int { return c.installs }

// Compact compacts id's log up to its commit index (the harness applies on commit).
func (c *C) Compact(id graft.NodeID) error {
	m, err := c.live(id)
	if err != nil {
		return err
	}
	_, err = c.step(id, &graft.Compact{Index: m.commit})
	return err
}

// Propose submits a random command to id and returns its result, or ErrCrashed.
func (c *C) Propose(id graft.NodeID) (*graft.ProposalResult, error) {
	if _, err := c.live(id); err != nil {
		return nil, nil //nolint:nilerr,nilnil // do not fail the harness
	}
	out, err := c.step(id, &graft.Propose{ID: 0, Data: randomBytes(c.rng, 16)})
	if err != nil {
		return nil, err
	}
	res, err := checkProposal(out)
	if err != nil {
		return nil, fmt.Errorf("node %d, input *graft.Propose: %w", id, err)
	}
	return res, nil
}

// Transfer asks leader from to hand leadership over to to, or returns ErrCrashed.
func (c *C) Transfer(from, to graft.NodeID) error {
	if _, err := c.live(from); err != nil {
		return nil //nolint:nilerr // do not fail the harness
	}
	_, err := c.step(from, &graft.TransferLeadership{To: to})
	return err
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
func (c *C) chance(percent int) bool {
	return percent > 0 && c.rng.IntN(100) < percent
}
