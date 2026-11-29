package graft

import (
	"reflect"
	"testing"
)

func tickUntil(n *nodeState) []Output {
	for range 2 * ElectionTicks {
		if out := n.step(&Tick{}); out != nil {
			return out
		}
	}
	return nil
}

func TestElectionTimeoutStartsPreVote(t *testing.T) {
	t.Parallel()

	// Pre-vote first: term and vote unchanged, so no PersistState.
	n := newNodeState(1, []NodeID{2, 3}, 0)
	got := tickUntil(n)

	pv := &PreVote{
		Term: 1,
	}
	want := []Output{
		n.send(2, pv),
		n.send(3, pv),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if n.role.kind() != RolePreCandidate || n.persistent.currentTerm != 0 {
		t.Fatalf("role=%s term=%d", n.role.kind(), n.persistent.currentTerm)
	}
}

func TestSingleNodeBecomesLeader(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, nil, 0)
	tickUntil(n)
	if n.role.kind() != RoleLeader {
		t.Fatalf("role=%s, want leader", n.role.kind())
	}
}

func TestRequestVote(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		setup   func(n *nodeState)
		req     RequestVote
		granted bool
	}{
		{"grant", func(*nodeState) {}, RequestVote{Term: 1}, true},
		{
			"stale term", func(n *nodeState) { n.persistent.currentTerm = 2 },
			RequestVote{Term: 1},
			false,
		},
		{
			"already voted",
			func(n *nodeState) { n.persistent.currentTerm, n.persistent.votedFor = 1, 3 },
			RequestVote{Term: 1},
			false,
		},
		{
			"same candidate",
			func(n *nodeState) { n.persistent.currentTerm, n.persistent.votedFor = 1, 2 },
			RequestVote{Term: 1},
			true,
		},
		{
			"log behind", func(n *nodeState) {
				n.persistent.log = raftLog{entries: []Entry{{Term: 1, Index: 1}}}
			},
			RequestVote{Term: 2},
			false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			n := newNodeState(1, []NodeID{2, 3}, 0)
			tt.setup(n)
			out := n.step(recv(2, &tt.req))

			resp := out[len(out)-1].(*Send).Message.(*RequestVoteResponse)
			if resp.VoteGranted != tt.granted {
				t.Fatalf("granted=%v, want %v", resp.VoteGranted, tt.granted)
			}
		})
	}
}

// TestPreVoteRejectedWithLiveLeader: a follower that just heard from a leader refuses a
// pre-vote, even with a higher term and an up-to-date log (thesis §9.6).
func TestPreVoteRejectedWithLiveLeader(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, []NodeID{2, 3}, 0)
	n.step(recv(2, &AppendEntries{
		Term: 1,
	}))
	out := n.step(recv(3, &PreVote{
		Term: 2,
	}))

	resp := out[len(out)-1].(*Send).Message.(*PreVoteResponse)
	if resp.VoteGranted || n.persistent.currentTerm != 1 {
		t.Fatalf("granted=%v term=%d", resp.VoteGranted, n.persistent.currentTerm)
	}
}

// TestPreVoteMajorityStartsElection: a pre-candidate with a majority of grants becomes
// candidate for term+1 and sends RequestVote.
func TestPreVoteMajorityStartsElection(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, []NodeID{2, 3}, 0)
	tickUntil(n)
	out := n.step(recv(2, &PreVoteResponse{
		Term:        1,
		VoteGranted: true,
	}))

	if n.role.kind() != RoleCandidate || n.persistent.currentTerm != 1 {
		t.Fatalf("role=%s term=%d", n.role.kind(), n.persistent.currentTerm)
	}
	if _, ok := out[len(out)-1].(*Send).Message.(*RequestVote); !ok {
		t.Fatalf("last output %+v, want RequestVote", out[len(out)-1])
	}
}
