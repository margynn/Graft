package graft

import (
	"iter"
	"slices"
)

// peers preserves iteration order and supports constant-time membership checks.
type peers struct {
	_ids []NodeID
	_set map[NodeID]struct{}
}

func newPeers(ids []NodeID) peers {
	p := peers{
		_ids: slices.Clone(ids),
		_set: make(map[NodeID]struct{}, len(ids)),
	}
	for _, id := range p._ids {
		p._set[id] = struct{}{}
	}
	return p
}

func (p peers) all() iter.Seq2[int, NodeID] { return slices.All(p._ids) }

func (p peers) at(index int) NodeID { return p._ids[index] }

func (p peers) contains(id NodeID) bool {
	_, ok := p._set[id]
	return ok
}

func (p peers) len() int { return len(p._ids) }
