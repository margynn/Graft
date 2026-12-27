package core

import (
	"reflect"
	"testing"
)

func recv(from NodeID, m Message) *Receive {
	return &Receive{
		Envelope{
			From:    from,
			To:      1,
			Message: m,
		},
	}
}

func leaderAt(term Term) *nodeState {
	n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{2, 3}}}})
	n.persistent.currentTerm = term - 1
	n.becomeCandidate()
	n.becomeLeader()
	// Settle the no-op as a real Step would, then as if peers replicated it.
	n.persistent.log.takeWritten()
	l := n.role.(*leader)
	for p := range n.members.all() {
		l.acknowledge(p, n.persistent.log.lastIndex())
	}
	n.advanceCommit()
	return n
}

func TestStepPersistsOnceFirst(t *testing.T) {
	t.Parallel()

	// Higher term (step-down) and vote grant in the same Step: one PersistState, first.
	n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{2, 3}}}})
	got := n.step(recv(2, &RequestVote{
		Term: 5,
	}))

	want := []Output{
		&Persist{
			Term:     5,
			VotedFor: 2,
			Config:   Config{Voters: []NodeID{2, 3}},
		},
		n.send(2, &RequestVoteResponse{
			Term:        5,
			VoteGranted: true,
		}),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestStepNoPersistWhenUnchanged(t *testing.T) {
	t.Parallel()

	n := leaderAt(2)
	for _, o := range n.step(&Tick{}) {
		if _, ok := o.(*Persist); ok {
			t.Fatal("unexpected PersistState on heartbeat")
		}
	}
}

func TestStepLeaderTickSendsHeartbeats(t *testing.T) {
	t.Parallel()

	n := leaderAt(2)
	got := n.step(&Tick{})

	hb := &AppendEntries{
		Term:         2,
		PrevLogIndex: 1, // the settled no-op
		PrevLogTerm:  2,
		LeaderCommit: 1,
		Entries:      []Entry{},
	}
	want := []Output{n.send(2, hb), n.send(3, hb)}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestStepHigherTermStepsDown(t *testing.T) {
	t.Parallel()

	n := leaderAt(2)
	n.step(recv(2, &AppendEntriesResponse{Term: 3}))

	if n.role.kind() != RoleFollower || n.persistent.currentTerm != 3 || n.lead != None {
		t.Fatalf("role=%s term=%d lead=%d", n.role.kind(), n.persistent.currentTerm, n.lead)
	}
}

func TestStepHeartbeatRecordsLeader(t *testing.T) {
	t.Parallel()

	// Candidate hears a leader of the same term: follows it, keeps its vote.
	n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{2, 3}}}})
	n.becomeCandidate()
	n.step(recv(2, &AppendEntries{
		Term: 1,
	}))

	if n.role.kind() != RoleFollower || n.lead != 2 || n.persistent.votedFor != 1 {
		t.Fatalf("role=%s lead=%d vote=%d", n.role.kind(), n.lead, n.persistent.votedFor)
	}
}

func TestStepPreVoteDoesNotStepDown(t *testing.T) {
	t.Parallel()

	n := leaderAt(2)
	n.step(recv(2, &PreVote{
		Term: 9,
	}))

	if n.role.kind() != RoleLeader || n.persistent.currentTerm != 2 {
		t.Fatalf("role=%s term=%d", n.role.kind(), n.persistent.currentTerm)
	}
}

func TestStepDropsMisrouted(t *testing.T) {
	t.Parallel()

	n := leaderAt(2)
	out := n.step(&Receive{
		Envelope{
			From:    2,
			To:      9,
			Message: &AppendEntriesResponse{Term: 3},
		},
	})

	if out != nil || n.role.kind() != RoleLeader || n.persistent.currentTerm != 2 {
		t.Fatalf("out=%v role=%s term=%d", out, n.role.kind(), n.persistent.currentTerm)
	}
}

func TestStepDropsMessagesFromNonPeers(t *testing.T) {
	t.Parallel()

	tests := map[string]Message{
		"pre-vote":                &PreVote{Term: 9},
		"pre-vote response":       &PreVoteResponse{Term: 9, VoteGranted: true},
		"request vote":            &RequestVote{Term: 9},
		"request vote response":   &RequestVoteResponse{Term: 9, VoteGranted: true},
		"append entries":          &AppendEntries{Term: 9},
		"append entries response": &AppendEntriesResponse{Term: 9, Success: true},
	}
	for name, message := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			n := leaderAt(2)
			l := n.role.(*leader)
			if out := n.step(recv(99, message)); out != nil {
				t.Fatalf("non-peer produced outputs: %v", out)
			}
			if n.role != l || n.persistent.currentTerm != 2 || n.lead != 1 ||
				n.persistent.votedFor != 1 || n.elapsed != 0 ||
				len(l.recentActive) != 0 || len(l.matchIndex) != 2 || len(l.nextIndex) != 2 {
				t.Fatalf("non-peer changed node state: %+v", n)
			}
		})
	}
}

func TestStepCheckQuorum(t *testing.T) {
	t.Parallel()

	// One response in the window keeps a 3-node leader (2/3 with self).
	n := leaderAt(2)
	n.step(recv(2, &AppendEntriesResponse{Term: 2}))
	for range ElectionTicks {
		n.step(&Tick{})
	}
	if n.role.kind() != RoleLeader {
		t.Fatalf("with quorum: role=%s, want leader", n.role.kind())
	}

	// No response in the next window: step down, same term, nothing persisted.
	var out []Output
	for range ElectionTicks {
		out = n.step(&Tick{})
	}
	if n.role.kind() != RoleFollower || n.persistent.currentTerm != 2 || out != nil {
		t.Fatalf("without quorum: role=%s term=%d out=%v",
			n.role.kind(), n.persistent.currentTerm, out)
	}
}

func TestStepCheckQuorumIgnoresStaleResponse(t *testing.T) {
	t.Parallel()

	n := leaderAt(2)
	n.step(recv(2, &AppendEntriesResponse{Term: 1}))
	if l := n.role.(*leader); len(l.recentActive) != 0 {
		t.Fatalf("stale response counted: %v", l.recentActive)
	}
}

type unknownMessage struct{}

func (*unknownMessage) Type() MessageType { return MsgInvalid }
func (*unknownMessage) term() Term        { return 0 }
func (*unknownMessage) isMessage()        {}

func TestIgnoreUnknownMessageType(t *testing.T) {
	t.Parallel()
	n := leaderAt(2)
	cases := []Envelope{
		{From: n.id, To: n.id, Message: nil},
		{From: None, To: n.id, Message: &PreVote{}},
		{From: 2, To: n.id, Message: &unknownMessage{}},
	}
	for _, c := range cases {
		if out := n.onReceive(c); out != nil {
			t.Fatalf("expected empty response: %v", c)
		}
	}
}
