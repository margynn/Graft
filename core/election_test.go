package core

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
	n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{1, 2, 3}}}})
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

	n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{1}}}})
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
				n.persistent.log = raftLog{
					entries: []Entry{{Term: 1, Index: 1, Content: EntryNoop{}}},
				}
			},
			RequestVote{Term: 2},
			false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			n := newNodeState(1, &options{
				persist: Persist{Config: Config{Voters: []NodeID{1, 2, 3}}},
			})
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

	n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{1, 2, 3}}}})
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

	n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{1, 2, 3}}}})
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

// wonElection returns a candidate at term 2 with one entry of term 1, and the outputs of
// the Step in which it wins with peer 2's vote (self + 2 = majority of 3).
func wonElection(t *testing.T) (*nodeState, []Output) {
	t.Helper()
	n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{2, 3}}}})
	n.persistent.log = raftLog{
		entries: []Entry{{Index: 1, Term: 1, Content: EntryPropose{Data: []byte("x")}}},
	}
	n.persistent.currentTerm = 1
	n.becomeCandidate() // term 2
	out := n.step(recv(2, &RequestVoteResponse{Term: 2, VoteGranted: true}))
	if n.role.kind() != RoleLeader {
		t.Fatalf("role=%s, want leader", n.role.kind())
	}
	return n, out
}

// A new leader appends a no-op (empty Data, current term), persists it before any Send,
// and replicates it right away with its first heartbeat.
func TestTakeLeadAppendsNoOp(t *testing.T) {
	t.Parallel()

	n, out := wonElection(t)
	noop := Entry{Index: 2, Term: 2, Content: EntryNoop{}}
	if got := n.persistent.log.fromIndex(2); !reflect.DeepEqual(got, []Entry{noop}) {
		t.Fatalf("log tail = %+v, want %+v", got, []Entry{noop})
	}

	wantPersist := &Persist{
		Term:     2,
		VotedFor: 1,
		Config:   Config{Voters: []NodeID{2, 3}},
		Entries:  []Entry{noop},
	}
	if !reflect.DeepEqual(out[0], wantPersist) {
		t.Fatalf("first output = %+v, want %+v", out[0], wantPersist)
	}
	sent := map[NodeID]bool{}
	for _, o := range out[1:] {
		switch o := o.(type) {
		case *Send:
			m, ok := o.Message.(*AppendEntries)
			if !ok || m.PrevLogIndex != 1 || m.PrevLogTerm != 1 ||
				!reflect.DeepEqual(m.Entries, []Entry{noop}) {
				t.Fatalf("Send to %d = %+v, want AppendEntries carrying the no-op", o.To, o.Message)
			}
			sent[o.To] = true
		case *Commit:
			t.Fatalf("committed without a quorum: %+v", o)
		default:
			t.Fatalf("unexpected output after PersistEntries: %+v", o)
		}
	}
	if !sent[2] || !sent[3] {
		t.Fatalf("no-op sent to %v, want peers 2 and 3", sent)
	}
}

// In a single-node cluster the no-op commits in the Step that elects the node.
func TestSingleNodeCommitsNoOp(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{1}}}})
	out := tickUntil(n)
	if n.role.kind() != RoleLeader {
		t.Fatalf("role=%s, want leader", n.role.kind())
	}
	noop := Entry{Index: 1, Term: n.persistent.currentTerm, Content: EntryNoop{}}
	if !reflect.DeepEqual(n.persistent.log.entries, []Entry{noop}) {
		t.Fatalf("log = %+v, want %+v", n.persistent.log.entries, []Entry{noop})
	}
	commit := &Commit{Index: 1, Entries: []Entry{noop}}
	if want := commit; !reflect.DeepEqual(out[len(out)-1], want) {
		t.Fatalf("last output = %+v, want %+v", out[len(out)-1], want)
	}
}

// Why the no-op exists (Figure 8): an earlier-term entry on a majority is not committed
// by counting; once the no-op is on a majority, it commits and the old entry with it,
// without waiting for a client proposal.
func TestNoOpCommitsEarlierTermEntry(t *testing.T) {
	t.Parallel()

	n, _ := wonElection(t)

	// Peer 2 holds the term-1 entry only: majority for index 1, but not committed.
	for _, o := range n.step(recv(2, &AppendEntriesResponse{Term: 2, Success: true, MatchIndex: 1})) {
		if _, ok := o.(*Commit); ok {
			t.Fatalf("committed an earlier-term entry by counting: %+v", o)
		}
	}
	if n.volatile.commitIndex != 0 {
		t.Fatalf("commitIndex = %d, want 0", n.volatile.commitIndex)
	}

	// Peer 2 acknowledges the no-op: both entries commit.
	out := n.step(recv(2, &AppendEntriesResponse{Term: 2, Success: true, MatchIndex: 2}))
	commit := &Commit{Index: 2, Entries: n.persistent.log.entries[:2]}
	if want := commit; !reflect.DeepEqual(out[len(out)-1], want) {
		t.Fatalf("last output = %+v, want %+v", out, want)
	}
}
