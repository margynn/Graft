// Package cluster provides a deterministic simulation harness for graft, driven only
// through its public API.
package cluster

import (
	"fmt"
	"math/rand/v2"

	"github.com/margynn/graft"
)

// C simulates nodes over an in-memory network.
type C struct {
	// Cluster members.
	ids   []graft.NodeID
	nodes map[graft.NodeID]*member

	// Topology.
	isolated map[graft.NodeID]bool

	// Communication.
	inflight []graft.Envelope
	delayed  []graft.Envelope

	// Chaos testing.
	rng   *rand.Rand
	chaos bool
}

type member struct {
	raft   *graft.Node
	commit graft.Index
	disk   disk
}

// disk define the persistent storage of a raft member.
type disk struct {
	state graft.PersistState
	log   []graft.Entry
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
	chaosDelayPercent     = 20 // latency is geometric, P(k ticks) = 0.X^k
)

// New returns a cluster of n nodes with ids 1..n, all followers at term 0.
func New(n int, opts ...Option) (*C, error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	c := &C{
		ids:      makeIDs(n),
		nodes:    make(map[graft.NodeID]*member, n),
		isolated: make(map[graft.NodeID]bool),
		rng:      rand.New(rand.NewPCG(o.seed, 0)), //nolint:gosec // Timing jitter, not security.
		chaos:    o.chaos,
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
				state: graft.PersistState{
					Term:     graft.Term(0),
					VotedFor: graft.None,
				},
				log: []graft.Entry{},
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

// Isolate cuts id off from the others.
func (c *C) Isolate(id graft.NodeID) { c.isolated[id] = true }

// Heal reconnects id.
func (c *C) Heal(id graft.NodeID) { delete(c.isolated, id) }

// Tick runs one round: delayed messages may arrive, every node advances one tick, then
// the network delivers this tick's messages, including the replies they trigger, until
// none is left. Messages held back by chaos wait for a later tick.
func (c *C) Tick() {
	c.release()
	for _, id := range c.ids {
		c.send(c.nodes[id].raft.Step(&graft.Tick{}))
	}
	c.deliver()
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

func (c *C) Ticks(n int) {
	for range n {
		c.Tick()
	}
}

// Leaders returns the non-isolated nodes that believe they are leader.
func (c *C) Leaders() []graft.NodeID {
	var ls []graft.NodeID
	for _, id := range c.ids {
		if !c.isolated[id] && c.nodes[id].raft.Role() == graft.RoleLeader {
			ls = append(ls, id)
		}
	}
	return ls
}

// send puts the Send outputs on the network, dropping those that cannot be delivered.
func (c *C) send(out []graft.Output) {
	for _, o := range out {
		s, ok := o.(*graft.Send)
		if !ok || !c.reachable(s.Envelope) {
			continue // unplugged: always dropped, chaos never sees it
		}
		if c.chaos && c.rng.IntN(100) < chaosDropPercent {
			continue // plugged but bad cable: sometimes dropped
		}
		if c.chaos && c.rng.IntN(100) < chaosDuplicatePercent {
			// The copy arrives a tick later or more: no duplicate storm within one tick.
			c.delayed = append(c.delayed, s.Envelope)
		}
		if c.chaos && c.rng.IntN(100) < chaosDelayPercent {
			c.delayed = append(c.delayed, s.Envelope) // latency
			continue
		}
		c.inflight = append(c.inflight, s.Envelope)
	}
}

// deliver processes this tick's messages in FIFO order (sometimes shuffled under chaos)
// until the queue is empty.
func (c *C) deliver() {
	// c.rng, not the global rand: the same seed must replay the same run.
	if c.chaos && c.rng.IntN(100) < chaosShufflePercent {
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
		responses := c.nodes[env.To].raft.Step(&graft.Receive{Envelope: env})
		c.send(responses)
	}
}

// reachable reports whether env can cross the network: neither end is isolated.
func (c *C) reachable(env graft.Envelope) bool {
	return !c.isolated[env.From] && !c.isolated[env.To]
}
