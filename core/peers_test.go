package core

import (
	"reflect"
	"testing"
)

func TestPeers(t *testing.T) {
	t.Parallel()

	ids := []NodeID{3, 2, 4}
	p := newPeers(ids)
	ids[0] = 99
	var got []NodeID
	for _, id := range p.all() {
		got = append(got, id)
	}
	if p.len() != 3 || !reflect.DeepEqual(got, []NodeID{3, 2, 4}) || p.at(0) != 3 {
		t.Fatalf("order or ownership: %v", got)
	}
	for _, tt := range []struct {
		id   NodeID
		want bool
	}{
		{3, true}, {2, true}, {4, true}, {99, false}, {None, false},
	} {
		if got := p.contains(tt.id); got != tt.want {
			t.Errorf("contains(%d) = %t, want %t", tt.id, got, tt.want)
		}
	}
}

func TestPeersEmpty(t *testing.T) {
	t.Parallel()

	p := newPeers(nil)
	if p.len() != 0 || p.contains(2) {
		t.Fatalf("empty peers: %+v", p)
	}
}

func TestPeersAddRemove(t *testing.T) {
	t.Parallel()

	p := newPeers([]NodeID{1, 2})
	if p.add(2) || !p.add(3) || p.len() != 3 {
		t.Fatalf("add failed: %+v", p)
	}
	if p.remove(99) || !p.remove(2) || p.contains(2) || p.len() != 2 {
		t.Fatalf("remove failed: %+v", p)
	}
	if !reflect.DeepEqual(p._ids, []NodeID{1, 3}) {
		t.Fatalf("order broken after remove: %v", p._ids)
	}
}

func TestMembership(t *testing.T) {
	t.Parallel()

	m := newMembership(Config{Voters: []NodeID{1, 2}})
	if m.addLearner(None) || m.addLearner(1) || !m.addLearner(3) || m.addLearner(3) {
		t.Fatalf("addLearner failed: %+v", m)
	}
	if !m.contains(3) || m.voters.contains(3) || !m.learners.contains(3) {
		t.Fatalf("learner state invalid: %+v", m)
	}
	if m.promoteLearner(1) || m.promoteLearner(99) || !m.promoteLearner(3) {
		t.Fatalf("promoteLearner failed: %+v", m)
	}
	if !m.voters.contains(3) || m.learners.contains(3) {
		t.Fatalf("promoted state invalid: %+v", m)
	}
	if m.remove(99) || !m.remove(2) || m.contains(2) {
		t.Fatalf("remove failed: %+v", m)
	}
	want := Config{Voters: []NodeID{1, 3}, Learners: []NodeID{}}
	if got := m.toConfig(); !reflect.DeepEqual(got, want) {
		t.Fatalf("toConfig() = %+v, want %+v", got, want)
	}
}

func TestPeersDedup(t *testing.T) {
	t.Parallel()

	p := newPeers([]NodeID{1, 2, 1, 3, 2})
	if p.len() != 3 || !reflect.DeepEqual(p._ids, []NodeID{1, 2, 3}) {
		t.Fatalf("dedup failed: %+v", p)
	}
	if !p.remove(1) || p.contains(1) || !reflect.DeepEqual(p._ids, []NodeID{2, 3}) {
		t.Fatalf("remove after dedup failed: %+v", p)
	}
}

func TestMembershipDedupAndAll(t *testing.T) {
	t.Parallel()

	m := newMembership(Config{
		Voters:   []NodeID{1, 2, 1},
		Learners: []NodeID{2, 3, 3, None, 4},
	})
	if m.len() != 4 || m.voters.len() != 2 || m.learners.len() != 2 {
		t.Fatalf("unexpected lengths: %+v", m)
	}
	var got []NodeID
	for id := range m.all() {
		got = append(got, id)
	}
	if !reflect.DeepEqual(got, []NodeID{1, 2, 3, 4}) {
		t.Fatalf("all() = %v, want [1 2 3 4]", got)
	}
}
