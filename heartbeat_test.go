package graft

import (
	"reflect"
	"testing"
)

func TestHeartbeat(t *testing.T) {
	t.Parallel()

	a := Entry{Index: 1, Term: 1}
	b := Entry{Index: 2, Term: 2}
	c := Entry{Index: 3, Term: 2}
	tests := map[string]struct {
		entries []Entry
		next    map[NodeID]Index
		commit  Index
		want    map[NodeID]AppendEntries
	}{
		"empty log": {
			next: map[NodeID]Index{2: 1, 3: 1},
			want: map[NodeID]AppendEntries{2: {Term: 3}, 3: {Term: 3}},
		},
		"up to date": {
			entries: []Entry{a, b, c},
			next:    map[NodeID]Index{2: 4, 3: 4},
			commit:  2,
			want: map[NodeID]AppendEntries{
				2: {Term: 3, PrevLogIndex: 3, PrevLogTerm: 2, LeaderCommit: 2, Entries: []Entry{}},
				3: {Term: 3, PrevLogIndex: 3, PrevLogTerm: 2, LeaderCommit: 2, Entries: []Entry{}},
			},
		},
		"different follower positions": {
			entries: []Entry{a, b, c},
			next:    map[NodeID]Index{2: 1, 3: 2},
			commit:  1,
			want: map[NodeID]AppendEntries{
				2: {Term: 3, Entries: []Entry{a, b, c}, LeaderCommit: 1},
				3: {
					Term:         3,
					PrevLogIndex: 1,
					PrevLogTerm:  1,
					Entries:      []Entry{b, c},
					LeaderCommit: 1,
				},
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			n := leaderAt(3)
			n.persistent.log = raftLog{entries: tt.entries}
			n.volatile.commitIndex = tt.commit
			n.role.(*leader).nextIndex = tt.next
			got := n.heartbeat()
			want := make([]Output, 0, len(n.peers))
			for _, peer := range n.peers {
				m := tt.want[peer]
				want = append(want, n.send(peer, &m))
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("heartbeat = %+v, want %+v", got, want)
			}
			for _, out := range got {
				m := out.(*Send).Message.(*AppendEntries)
				if !m.hasContiguousEntries() {
					t.Errorf("noncontiguous message: %+v", m)
				}
			}
		})
	}
}

func TestHeartbeatInvalidNextIndex(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		next map[NodeID]Index
	}{
		"missing": {
			next: map[NodeID]Index{},
		},
		"zero": {
			next: map[NodeID]Index{2: 0},
		},
		"beyond end": {
			next: map[NodeID]Index{2: 3},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			n := leaderAt(2)
			n.persistent.log = raftLog{entries: []Entry{{Index: 1, Term: 1}}}
			n.role.(*leader).nextIndex = tt.next
			defer func() {
				if got := recover(); got != "graft: follower nextIndex out of bounds" {
					t.Errorf("panic = %v, want nextIndex bounds panic", got)
				}
			}()
			n.heartbeat()
		})
	}
}

func TestHeartbeatNonLeader(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, []NodeID{2, 3}, 0)
	if got := n.heartbeat(); got != nil {
		t.Fatalf("follower heartbeat = %+v, want nil", got)
	}
}
