package graft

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
