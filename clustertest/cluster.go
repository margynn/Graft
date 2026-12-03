// Package cluster provides a deterministic simulation harness for graft, driven only
// through its public API.
package cluster

import (
	"fmt"
	"math/rand/v2"
	"slices"

	"github.com/margynn/graft"
)

// C simulates nodes over an in-memory network.
type C struct {
	// Cluster members.
	ids   []graft.NodeID
	nodes map[graft.NodeID]*member

	// Topology.
	isolated map[graft.NodeID]struct{}
	crashed  map[graft.NodeID]struct{}

	// Communication.
	inflight []graft.Envelope
	delayed  []graft.Envelope

	// Chaos testing.
	rng  *rand.Rand
	opts options

	// Invariants (see invariants.go).
	leaders   map[graft.Term]graft.NodeID // Election Safety: the leader of each term
	committed []graft.Entry               // State Machine Safety: entries committed so far
}

type member struct {
	raft   *graft.Node
	commit graft.Index
	disk   disk
}

// disk define the persistent storage of a raft member.
type disk struct {
	state graft.Persist
}

// Option configures New.
type Option func(*options)

type options struct {
	chaos bool
	seed  uint64
}

// WithSeed makes the randomness deterministic. Default 0.
func WithSeed(seed uint64) Option {
	return func(o *options) { o.seed = seed }
}

// WithChaos makes the network unreliable: drop, duplication, latency, reordering, all
// drawn from the seed. Default: false.
func WithChaos() Option {
	return func(o *options) { o.chaos = true }
}

// Chaos parameters (WithChaos), in percent, drawn with rng.IntN(100). They only degrade
// messages the topology allows (see reachable): chaos never reconnects an isolated node.
const (
	chaosDropPercent      = 20 // message lost
	chaosDuplicatePercent = 20 // message delivered twice, the copy one tick later or more
	chaosShufflePercent   = 50 // this tick's messages delivered in random order
	chaosDelayPercent     = 50 // latency is geometric, P(k ticks) = 0.X^k
	chaosCrashPercent     = 5  // a live node crashes this tick
	chaosRestartPercent   = 40 // a chaos-crashed node restarts this tick
)

// New returns a cluster of n nodes with ids 1..n, all followers at term 0.
func New(n int, opts ...Option) (*C, error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	c := &C{
		ids:       makeIDs(n),
		nodes:     make(map[graft.NodeID]*member, n),
		isolated:  make(map[graft.NodeID]struct{}),
		crashed:   make(map[graft.NodeID]struct{}),
		leaders:   make(map[graft.Term]graft.NodeID),
		inflight:  make([]graft.Envelope, 0, n),
		delayed:   make([]graft.Envelope, 0, n),
		committed: make([]graft.Entry, 0, n),
		rng:       rand.New(rand.NewPCG(o.seed, 0)), //nolint:gosec // Timing jitter, not security.
		opts:      o,
	}
	for _, id := range c.ids {
		node, err := graft.NewNode(id, peers(c.ids, id), graft.WithSeed(o.seed))
		if err != nil {
			return nil, fmt.Errorf("node %d: %w", id, err)
		}
		c.nodes[id] = &member{
			raft:   node,
			commit: graft.Index(0),
			disk: disk{
				state: graft.Persist{
					Term:     graft.Term(0),
					VotedFor: graft.None,
					Entries:  []graft.Entry{},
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

// IDs returns the node ids.
func (c *C) IDs() []graft.NodeID { return c.ids }

// Node returns the node with the given id.
func (c *C) Node(id graft.NodeID) *graft.Node { return c.nodes[id].raft }

// Term returns the persisted term of id.
func (c *C) Term(id graft.NodeID) graft.Term { return c.nodes[id].disk.state.Term }

// Committed returns the number of committed logs.
func (c *C) Committed() int { return len(c.committed) }

// Commit returns the commit index of id.
func (c *C) Commit(id graft.NodeID) graft.Index { return c.nodes[id].commit }

// Isolate cuts id off from the others.
func (c *C) Isolate(id graft.NodeID) {
	if c.opts.chaos {
		panic("do not use with chaos")
	}
	c.isolated[id] = struct{}{}
}

// Heal reconnects id.
func (c *C) Heal(id graft.NodeID) {
	if c.opts.chaos {
		panic("do not use with chaos")
	}
	delete(c.isolated, id)
}

// Crash stops id: its volatile state (node, commit) is lost, its disk is kept. A crashed
// node neither ticks, sends nor receives until Restart.
func (c *C) Crash(id graft.NodeID) {
	if c.opts.chaos {
		panic("do not use with chaos")
	}
	c.crash(id)
}

func (c *C) crash(id graft.NodeID) {
	c.crashed[id] = struct{}{}
	c.nodes[id].commit = graft.Index(0)
	c.nodes[id].raft = nil
}

// Restart brings a crashed id back from its disk (term, vote, log), as after a reboot.
// No-op if id is not crashed. Fails if graft rejects the disk content.
func (c *C) Restart(id graft.NodeID) error {
	if c.opts.chaos {
		panic("do not use with chaos")
	}
	return c.restart(id)
}

// Transfer asks leader from to hand leadership over to to.
func (c *C) Transfer(from, to graft.NodeID) error {
	if _, ok := c.crashed[from]; ok {
		return nil
	}
	_, err := c.step(from, &graft.TransferLeadership{To: to})
	return err
}

func (c *C) restart(id graft.NodeID) error {
	if _, ok := c.crashed[id]; !ok {
		return nil // no-op on healthy node
	}
	node, err := graft.NewNode(
		id,
		peers(c.ids, id),
		graft.WithSeed(c.opts.seed),
		graft.WithState(c.nodes[id].disk.state),
	)
	if err != nil {
		return fmt.Errorf("node %d restart: %w", id, err)
	}
	delete(c.crashed, id)
	c.nodes[id].raft = node
	return nil
}

func (c *C) crashes() error {
	if !c.opts.chaos {
		return nil
	}
	for _, id := range c.ids {
		// Restart crashed nodes
		if _, crashed := c.crashed[id]; crashed {
			if c.rng.IntN(100) < chaosRestartPercent {
				if err := c.restart(id); err != nil {
					return err
				}
			}
			continue
		}
		// Crash new nodes
		if c.rng.IntN(100) < chaosCrashPercent {
			c.crash(id)
		}
	}
	return nil
}

// Propose an entry to a node.
func (c *C) Propose(id graft.NodeID) (*graft.ProposalResult, error) {
	if _, ok := c.crashed[id]; ok {
		return &graft.ProposalResult{
			ID:       0,
			Accepted: false,
			Index:    0,
			Term:     0,
			Leader:   graft.None,
		}, nil
	}
	out, err := c.step(id, &graft.Propose{
		ID:   0,
		Data: randomBytes(c.rng, 32),
	})
	if err != nil {
		return nil, err
	}
	res, err := checkProposal(out)
	if err != nil {
		return nil, fmt.Errorf("node %d, input *graft.Propose: %w", id, err)
	}
	return res, nil
}

func randomBytes(r *rand.Rand, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(r.Uint64()) //nolint:gosec // generator.
	}
	return b
}

// Tick runs one round: delayed messages may arrive, every node advances one tick, then
// the network delivers this tick's messages, including the replies they trigger, until
// none is left. Messages held back by chaos wait for a later tick.
func (c *C) Tick() error {
	if err := c.crashes(); err != nil {
		return err
	}
	c.release()
	for _, id := range c.ids {
		if _, ok := c.crashed[id]; ok {
			continue
		}
		if _, err := c.step(id, &graft.Tick{}); err != nil {
			return err
		}
	}
	if err := c.deliver(); err != nil {
		return err
	}
	return c.checkLogMatching() // across nodes: once per tick, too costly per Step
}

// release moves each delayed message to this tick, unless chaos holds it back once more.
func (c *C) release() {
	var still []graft.Envelope
	for _, env := range c.delayed {
		if c.rng.IntN(100) < chaosDelayPercent {
			still = append(still, env) // late again
		} else {
			c.inflight = append(c.inflight, env)
		}
	}
	c.delayed = still
}

func (c *C) Ticks(n int) error {
	for range n {
		if err := c.Tick(); err != nil {
			return err
		}
	}
	return nil
}

// Leaders returns the non-isolated nodes that believe they are leader.
func (c *C) Leaders() []graft.NodeID {
	var ls []graft.NodeID
	for _, id := range c.ids {
		_, isolated := c.isolated[id]
		_, crashed := c.crashed[id]
		if !isolated && !crashed && c.nodes[id].raft.Role() == graft.RoleLeader {
			ls = append(ls, id)
		}
	}
	return ls
}

// step applies input on a given node and returns the first invariant violation.
func (c *C) step(id graft.NodeID, input graft.Input) ([]graft.Output, error) {
	node := c.nodes[id]
	wasLeader := node.raft.Role() == graft.RoleLeader
	out := node.raft.Step(input)
	if err := c.apply(id, out); err != nil {
		return nil, fmt.Errorf("node %d, input %T: %w", id, input, err)
	}
	if err := c.checkLeader(id, wasLeader); err != nil {
		return nil, fmt.Errorf("node %d, input %T: %w", id, input, err)
	}
	return out, nil
}

// apply performs out in order on node's disk and the network. Each output is checked
// first (see invariants.go), then applied.
func (c *C) apply(id graft.NodeID, out []graft.Output) error {
	node := c.nodes[id]
	if err := checkOrder(out); err != nil {
		return err
	}
	isLeader := node.raft.Role() == graft.RoleLeader
	for _, o := range out {
		switch e := o.(type) {
		case *graft.Persist:
			if err := checkState(node.disk.state, *e); err != nil {
				return err
			}
			node.disk.state.Term, node.disk.state.VotedFor = e.Term, e.VotedFor
			if len(e.Entries) > 0 { // nil: log unchanged
				if err := checkEntries(node, e.Entries, isLeader); err != nil {
					return err
				}
				node.disk.state.Entries = slices.Concat(
					node.disk.state.Entries[:e.Entries[0].Index-1],
					e.Entries,
				)
			}

		case *graft.Commit:
			if err := c.checkCommit(node, e.Index); err != nil {
				return err
			}
			node.commit = e.Index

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

// send puts the Send outputs on the network, dropping those that cannot be delivered.
func (c *C) send(s *graft.Send) {
	if !c.reachable(s.Envelope) {
		return // unplugged: always dropped, chaos never sees it
	}
	if c.opts.chaos && c.rng.IntN(100) < chaosDropPercent {
		return // plugged but bad cable: sometimes dropped
	}
	if c.opts.chaos && c.rng.IntN(100) < chaosDuplicatePercent {
		// The copy arrives a tick later or more: no duplicate storm within one tick.
		c.delayed = append(c.delayed, s.Envelope)
	}
	if c.opts.chaos && c.rng.IntN(100) < chaosDelayPercent {
		c.delayed = append(c.delayed, s.Envelope) // latency
		return
	}
	c.inflight = append(c.inflight, s.Envelope)
}

// deliver processes this tick's messages in FIFO order (sometimes shuffled under chaos)
// until the queue is empty.
func (c *C) deliver() error {
	if c.opts.chaos && c.rng.IntN(100) < chaosShufflePercent {
		c.rng.Shuffle(len(c.inflight), func(i, j int) {
			c.inflight[i], c.inflight[j] = c.inflight[j], c.inflight[i]
		})
	}
	for len(c.inflight) != 0 {
		env := c.inflight[0]
		c.inflight = c.inflight[1:]
		// Checked again on arrival: a delayed message must not cross an Isolate that
		// happened while it was in flight.
		if !c.reachable(env) {
			continue
		}
		_, err := c.step(env.To, &graft.Receive{Envelope: env})
		if err != nil {
			return err
		}
	}
	return nil
}

// reachable reports whether env can cross the network: neither end is isolated or
// crashed. Messages in flight from a node that crashed since are dropped too.
func (c *C) reachable(env graft.Envelope) bool {
	_, fromIsolated := c.isolated[env.From]
	_, toIsolated := c.isolated[env.To]
	_, toCrashed := c.crashed[env.To]
	return !fromIsolated && !toIsolated && !toCrashed
}
