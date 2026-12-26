package core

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
		_ids: make([]NodeID, 0, len(ids)),
		_set: make(map[NodeID]struct{}, len(ids)),
	}
	for _, id := range ids {
		p.add(id)
	}
	return p
}

func (p *peers) all() iter.Seq2[int, NodeID] { return slices.All(p._ids) }

func (p *peers) add(id NodeID) bool {
	if _, ok := p._set[id]; ok {
		return false
	}
	if p._set == nil {
		p._set = make(map[NodeID]struct{})
	}
	p._set[id] = struct{}{}
	p._ids = append(p._ids, id)
	return true
}

func (p *peers) remove(id NodeID) bool {
	if _, ok := p._set[id]; !ok {
		return false
	}
	delete(p._set, id)
	if idx := slices.Index(p._ids, id); idx >= 0 {
		p._ids = slices.Delete(p._ids, idx, idx+1)
	}
	return true
}

func (p *peers) at(index int) NodeID { return p._ids[index] }

func (p *peers) contains(id NodeID) bool {
	_, ok := p._set[id]
	return ok
}

func (p *peers) len() int { return len(p._ids) }

type membership struct {
	voters   peers
	learners peers
}

func (m *membership) contains(id NodeID) bool {
	return m.voters.contains(id) || m.learners.contains(id)
}

func newMembership(cfg Config) membership {
	m := membership{
		voters:   newPeers(cfg.Voters),
		learners: newPeers(nil),
	}
	for _, id := range cfg.Learners {
		m.addLearner(id)
	}
	return m
}

func (m *membership) addLearner(id NodeID) bool {
	if id == None || m.voters.contains(id) {
		return false
	}
	return m.learners.add(id)
}

func (m *membership) promoteLearner(id NodeID) bool {
	if !m.learners.remove(id) {
		return false
	}
	return m.voters.add(id)
}

func (m *membership) remove(id NodeID) bool {
	return m.voters.remove(id) || m.learners.remove(id)
}

func (m *membership) toConfig() Config {
	return Config{
		Voters:   slices.Clone(m.voters._ids),
		Learners: slices.Clone(m.learners._ids),
	}
}

func (m *membership) len() int {
	return m.voters.len() + m.learners.len()
}

func (m *membership) all() iter.Seq[NodeID] {
	return func(yield func(NodeID) bool) {
		for _, id := range m.voters.all() {
			if !yield(id) {
				return
			}
		}
		for _, id := range m.learners.all() {
			if !yield(id) {
				return
			}
		}
	}
}
