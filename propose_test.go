package graft

import (
	"bytes"
	"reflect"
	"testing"
)

// proposalResult returns the single ProposalResult in out, wherever it is.
func proposalResult(t *testing.T, out []Output) *ProposalResult {
	t.Helper()
	var res *ProposalResult
	for _, o := range out {
		if r, ok := o.(*ProposalResult); ok {
			if res != nil {
				t.Fatalf("several ProposalResult in %+v", out)
			}
			res = r
		}
	}
	if res == nil {
		t.Fatalf("no ProposalResult in %+v", out)
	}
	return res
}

func TestProposeLeaderAppendsAndReplicates(t *testing.T) {
	t.Parallel()

	n := leaderAt(2)
	last := n.persistent.log.lastIndex()
	got := n.step(&Propose{Data: []byte("x")})

	if len(got) != 2+n.peers.len() {
		t.Fatalf("got %d outputs, want %d", len(got), 2+n.peers.len())
	}
	wantPersist := &Persist{
		Term:     2,
		VotedFor: 1,
		Entries:  []Entry{{Data: []byte("x"), Term: 2, Index: last + 1}},
	}
	want := &ProposalResult{Accepted: true, Index: last + 1, Term: 2, Leader: 1}
	if !reflect.DeepEqual(got[0], wantPersist) {
		t.Fatalf("got %+v, want %+v", got[1], wantPersist)
	}
	if !reflect.DeepEqual(got[1], want) {
		t.Fatalf("got %+v, want %+v", got[0], want)
	}
	e := n.persistent.log.fromIndex(last + 1)
	if len(e) != 1 || !bytes.Equal(e[0].Data, []byte("x")) || e[0].Term != 2 {
		t.Fatalf("log tail = %+v", e)
	}
	for i, p := range n.peers.all() {
		s, ok := got[2+i].(*Send)
		if !ok || s.To != p {
			t.Fatalf("output %d = %+v, want Send to %d", 2+i, got[2+i], p)
		}
		ae, ok := s.Message.(*AppendEntries)
		if !ok || len(ae.Entries) == 0 || ae.Entries[len(ae.Entries)-1].Index != last+1 {
			t.Fatalf("Send to %d does not carry the new entry: %+v", p, s.Message)
		}
	}
	if n.volatile.commitIndex > last {
		t.Fatal("committed without a quorum")
	}
}

func TestProposeIndexesIncrease(t *testing.T) {
	t.Parallel()

	n := leaderAt(2)
	first := proposalResult(t, n.step(&Propose{Data: []byte("a")}))
	second := proposalResult(t, n.step(&Propose{Data: []byte("b")}))
	if second.Index != first.Index+1 {
		t.Fatalf("indexes %d then %d, want consecutive", first.Index, second.Index)
	}
}

func TestProposeFollowerRejectsWithLeaderHint(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, []NodeID{2, 3}, 0)
	n.lead = 2
	last := n.persistent.log.lastIndex()
	got := n.step(&Propose{Data: []byte("x")})

	want := []Output{&ProposalResult{Leader: 2}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if n.persistent.log.lastIndex() != last {
		t.Fatal("follower appended to its log")
	}
}

func TestProposeUnknownLeader(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, []NodeID{2, 3}, 0)
	got := n.step(&Propose{Data: []byte("x")})

	want := []Output{&ProposalResult{Leader: None}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestProposeSingleNodeCommitsImmediately(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, nil, 0)
	n.persistent.currentTerm = 1
	n.becomeCandidate()
	n.becomeLeader()
	res := proposalResult(t, n.step(&Propose{Data: []byte("x")}))

	if !res.Accepted {
		t.Fatalf("got %+v, want accepted", res)
	}
	if n.volatile.commitIndex != res.Index {
		t.Fatalf("commitIndex = %d, want %d", n.volatile.commitIndex, res.Index)
	}
}

func TestProposeSingleNodeEmitsCommitLast(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, nil, 0)
	n.persistent.currentTerm = 1
	n.becomeCandidate()
	n.becomeLeader()
	got := n.step(&Propose{Data: []byte("x")})

	res := proposalResult(t, got)
	want := &Commit{Index: res.Index, Entries: n.persistent.log.entries[:res.Index]}
	if !reflect.DeepEqual(got[len(got)-1], want) {
		t.Fatalf("last output = %+v, want %+v", got[len(got)-1], want)
	}
}

func TestProposeNoCommitWithoutQuorum(t *testing.T) {
	t.Parallel()

	n := leaderAt(2)
	for _, o := range n.step(&Propose{Data: []byte("x")}) {
		if _, ok := o.(*Commit); ok {
			t.Fatalf("unexpected Commit without quorum: %+v", o)
		}
	}
}

// Empty data is reserved for the leader no-op: a proposal with it is rejected, on a leader
// as on a follower, without touching the log.
func TestProposeRejectsEmptyData(t *testing.T) {
	t.Parallel()

	for name, data := range map[string][]byte{"nil": nil, "empty": {}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			leaderNode := leaderAt(2)
			last := leaderNode.persistent.log.lastIndex()
			got := leaderNode.step(&Propose{Data: data})
			want := []Output{&ProposalResult{Leader: 1}} // leader itself rejected
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("leader: got %+v, want %+v", got, want)
			}
			if leaderNode.persistent.log.lastIndex() != last {
				t.Fatal("leader appended an empty proposal")
			}

			follower := newNodeState(1, []NodeID{2, 3}, 0)
			follower.lead = 2
			got = follower.step(&Propose{Data: data})
			want = []Output{&ProposalResult{Leader: 2}}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("follower: got %+v, want %+v", got, want)
			}
		})
	}
}
