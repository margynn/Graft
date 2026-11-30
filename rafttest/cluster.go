// Package rafttest provides a deterministic simulation harness for graft, driven only
// through its public API.
package rafttest

import (
	"fmt"

	"github.com/margynn/graft"
)

// Cluster simulates nodes over an in-memory network with instant, in-order delivery.
// Isolated nodes neither send nor receive. Persistence is assumed instantaneous.
type Cluster struct {
	nodes    map[graft.NodeID]*graft.Node
	isolated map[graft.NodeID]bool
	inflight []graft.Envelope // messages sent, not yet delivered
	ids      []graft.NodeID
}

// NewCluster returns a cluster of n nodes with ids 1..n, all followers at term 0.
func NewCluster(n int, seed uint64) (*Cluster, error) {
	c := &Cluster{
		nodes:    map[graft.NodeID]*graft.Node{},
		isolated: map[graft.NodeID]bool{},
	}
	for i := 1; i <= n; i++ {
		c.ids = append(c.ids, graft.NodeID(i))
	}
	for _, id := range c.ids {
		var peers []graft.NodeID
		for _, p := range c.ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		node, err := graft.NewNode(id, peers, graft.WithSeed(seed))
		if err != nil {
			return nil, fmt.Errorf("node %d: %w", id, err)
		}
		c.nodes[id] = node
	}
	return c, nil
}

// IDs returns the node ids.
func (c *Cluster) IDs() []graft.NodeID { return c.ids }

// Node returns the node with the given id.
func (c *Cluster) Node(id graft.NodeID) *graft.Node { return c.nodes[id] }

// Isolate cuts id off from the others.
func (c *Cluster) Isolate(id graft.NodeID) { c.isolated[id] = true }

// Heal reconnects id.
func (c *Cluster) Heal(id graft.NodeID) { delete(c.isolated, id) }

// Tick runs one round: every node advances one tick, then the network delivers every
// message, including the replies they trigger, until no message is in flight.
func (c *Cluster) Tick() {
	for _, id := range c.ids {
		c.send(c.nodes[id].Step(&graft.Tick{}))
	}
	c.deliver()
}

func (c *Cluster) Ticks(n int) {
	for range n {
		c.Tick()
	}
}

// Leaders returns the non-isolated nodes that believe they are leader.
func (c *Cluster) Leaders() []graft.NodeID {
	var ls []graft.NodeID
	for _, id := range c.ids {
		if !c.isolated[id] && c.nodes[id].Role() == graft.RoleLeader {
			ls = append(ls, id)
		}
	}
	return ls
}

// send puts the Send outputs on the network, dropping those that cannot be delivered.
func (c *Cluster) send(out []graft.Output) {
	for _, o := range out {
		if s, ok := o.(*graft.Send); ok && c.reachable(s.Envelope) {
			c.inflight = append(c.inflight, s.Envelope)
		}
	}
}

// deliver processes in-flight messages in FIFO order until the queue is empty.
func (c *Cluster) deliver() {
	for len(c.inflight) != 0 {
		env := c.inflight[0]
		c.inflight = c.inflight[1:]
		responses := c.nodes[env.To].Step(&graft.Receive{Envelope: env})
		c.send(responses)
	}
}

// reachable reports whether env can cross the network: neither end is isolated.
func (c *Cluster) reachable(env graft.Envelope) bool {
	return !c.isolated[env.From] && !c.isolated[env.To]
}
