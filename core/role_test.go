package graft

import (
	"math"
	"testing"
)

func TestLeaderAcknowledge(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		next, match         Index
		indices             []Index
		wantNext, wantMatch Index
	}{
		"new confirmation": {
			next:      1,
			indices:   []Index{3},
			wantNext:  4,
			wantMatch: 3,
		},
		"duplicate and delayed": {
			next:      1,
			indices:   []Index{3, 3, 1},
			wantNext:  4,
			wantMatch: 3,
		},
		"preserve next": {
			next:      5,
			match:     2,
			indices:   []Index{1},
			wantNext:  5,
			wantMatch: 2,
		},
		"zero confirmation": {
			next:     1,
			indices:  []Index{0},
			wantNext: 1,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			l := &leader{
				nextIndex:  map[NodeID]Index{2: tt.next},
				matchIndex: map[NodeID]Index{2: tt.match},
			}
			for _, index := range tt.indices {
				l.acknowledge(2, index)
			}
			if l.nextIndex[2] != tt.wantNext || l.matchIndex[2] != tt.wantMatch {
				t.Fatalf("next=%d match=%d, want %d %d",
					l.nextIndex[2], l.matchIndex[2], tt.wantNext, tt.wantMatch)
			}
		})
	}
}

func TestLeaderBackoff(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		next, match Index
		hints       []Index // one backoff call per hint
		wantNext    []Index
		wantChanged []bool
	}{
		"successive backoffs": {
			next:        3,
			hints:       []Index{2, 1, 0},
			wantNext:    []Index{2, 1, 1},
			wantChanged: []bool{true, true, false},
		},
		"index one": {
			next:        1,
			hints:       []Index{0},
			wantNext:    []Index{1},
			wantChanged: []bool{false},
		},
		"confirmed prefix": {
			next:        4,
			match:       2,
			hints:       []Index{3, 2},
			wantNext:    []Index{3, 3},
			wantChanged: []bool{true, false},
		},
		"jump to hint": {
			next:        10,
			match:       1,
			hints:       []Index{4},
			wantNext:    []Index{4},
			wantChanged: []bool{true},
		},
		"hint above next is a delayed rejection": {
			next:        5,
			hints:       []Index{8},
			wantNext:    []Index{4},
			wantChanged: []bool{true},
		},
		"zero hint stops at confirmed prefix": {
			next:        10,
			match:       3,
			hints:       []Index{0},
			wantNext:    []Index{4},
			wantChanged: []bool{true},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			l := &leader{
				nextIndex:  map[NodeID]Index{2: tt.next},
				matchIndex: map[NodeID]Index{2: tt.match},
			}
			for i, want := range tt.wantNext {
				if got := l.backoff(2, tt.hints[i]); got != tt.wantChanged[i] {
					t.Errorf("backoff %d: changed=%v, want %v", i, got, tt.wantChanged[i])
				}
				if l.nextIndex[2] != want || l.matchIndex[2] != tt.match {
					t.Fatalf("backoff %d: next=%d match=%d", i, l.nextIndex[2], l.matchIndex[2])
				}
			}
		})
	}
}

func TestRolesNames(t *testing.T) {
	t.Parallel()
	for m, want := range map[Role]string{
		RoleFollower:        "follower",
		RoleCandidate:       "candidate",
		RolePreCandidate:    "pre_candidate",
		RoleLeader:          "leader",
		Role(math.MaxUint8): "unknown",
	} {
		if got := m.String(); got != want {
			t.Fatalf("%v = %s, want %s", m, got, want)
		}
	}
}
