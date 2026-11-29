// Package rafttest provides a deterministic simulation harness for graft, driven only
// through its public API.
package rafttest

import (
	"fmt"

	"github.com/margynn/graft"
)

// Cluster simulates nodes with instant, in-order delivery. Isolated nodes neither send
// nor receive. Persistence is assumed instantaneous.
type Cluster struct {
	nodes    map[graft.NodeID]*graft.Node
	isolated map[graft.NodeID]bool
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
		node, err := graft.NewNode(id, peers, seed)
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

// Tick advances every node by one tick and delivers all resulting messages.
func (c *Cluster) Tick() {
	var queue []graft.Envelope
	for _, id := range c.ids {
		queue = append(queue, c.deliverable(c.nodes[id].Step(&graft.Tick{}))...)
	}
	for len(queue) > 0 {
		env := queue[0]
		out := c.nodes[env.To].Step(&graft.Receive{Envelope: env})
		queue = append(queue[1:], c.deliverable(out)...)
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

func (c *Cluster) deliverable(out []graft.Output) []graft.Envelope {
	var envs []graft.Envelope
	for _, o := range out {
		s, ok := o.(*graft.Send)
		if ok && !c.isolated[s.From] && !c.isolated[s.To] {
			envs = append(envs, s.Envelope)
		}
	}
	return envs
}
