package graft

import (
	"reflect"
	"testing"
)

func tickUntil(n *nodeState) []Output {
	for range 2 * ElectionTicks {
		if out := n.Step(&Tick{}); out != nil {
			return out
		}
	}
	return nil
}

func TestElectionTimeout(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, []NodeID{2, 3}, 0)
	got := tickUntil(n)

	vote := &RequestVote{
		Term:        1,
		CandidateID: 1,
	}
	want := []Output{
		&PersistState{
			Term:     1,
			VotedFor: 1,
		},
		n.send(2, vote),
		n.send(3, vote),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestSingleNodeBecomesLeader(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, nil, 0)
	tickUntil(n)
	if n.Role() != RoleLeader {
		t.Fatalf("role=%s, want leader", n.Role())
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
		{"grant", func(*nodeState) {}, RequestVote{Term: 1, CandidateID: 2}, true},
		{
			"stale term", func(n *nodeState) { n.persistent.currentTerm = 2 },
			RequestVote{Term: 1, CandidateID: 2},
			false,
		},
		{
			"already voted",
			func(n *nodeState) { n.persistent.currentTerm, n.persistent.votedFor = 1, 3 },
			RequestVote{Term: 1, CandidateID: 2},
			false,
		},
		{
			"same candidate",
			func(n *nodeState) { n.persistent.currentTerm, n.persistent.votedFor = 1, 2 },
			RequestVote{Term: 1, CandidateID: 2},
			true,
		},
		{
			"log behind", func(n *nodeState) { n.persistent.log = []Entry{{Term: 1, Index: 1}} },
			RequestVote{Term: 2, CandidateID: 2},
			false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			n := newNodeState(1, []NodeID{2, 3}, 0)
			tt.setup(n)
			out := n.Step(recv(2, &tt.req))

			resp := out[len(out)-1].(*Send).Message.(*RequestVoteResponse)
			if resp.VoteGranted != tt.granted {
				t.Fatalf("granted=%v, want %v", resp.VoteGranted, tt.granted)
			}
		})
	}
}

// TestElection runs a 3-node cluster with instant delivery and checks Election Safety.
func TestElection(t *testing.T) {
	t.Parallel()

	for seed := range uint64(50) {
		ids := []NodeID{1, 2, 3}
		nodes := map[NodeID]*nodeState{}
		for _, id := range ids {
			var peers []NodeID
			for _, p := range ids {
				if p != id {
					peers = append(peers, p)
				}
			}
			nodes[id] = newNodeState(id, peers, seed)
		}

		leaders := map[Term]NodeID{}
		for range 100 {
			var queue []Envelope
			for _, id := range ids {
				queue = append(queue, sends(nodes[id].Step(&Tick{}))...)
			}
			for len(queue) > 0 {
				e := queue[0]
				queue = append(queue[1:], sends(nodes[e.To].Step(&Receive{e}))...)
			}
			for _, id := range ids {
				n := nodes[id]
				if n.Role() != RoleLeader {
					continue
				}
				if l, ok := leaders[n.persistent.currentTerm]; ok && l != id {
					t.Fatalf("seed %d: two leaders in term %d", seed, n.persistent.currentTerm)
				}
				leaders[n.persistent.currentTerm] = id
			}
		}
		if len(leaders) == 0 {
			t.Fatalf("seed %d: no leader elected", seed)
		}
	}
}

func sends(out []Output) []Envelope {
	var es []Envelope
	for _, o := range out {
		if s, ok := o.(*Send); ok {
			es = append(es, s.Envelope)
		}
	}
	return es
}
