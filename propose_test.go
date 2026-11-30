package graft

import (
	"bytes"
	"reflect"
	"testing"
)

func TestProposeLeaderAppendsAndReplicates(t *testing.T) {
	t.Parallel()

	n := leaderAt(2)
	last := n.persistent.log.lastIndex()
	got := n.step(&Propose{Data: []byte("x")})

	if len(got) != 2+len(n.peers) {
		t.Fatalf("got %d outputs, want %d", len(got), 2+len(n.peers))
	}
	wantPersist := &PersistEntries{
		Entries: []Entry{{Data: []byte("x"), Term: 2, Index: last + 1}},
	}
	if !reflect.DeepEqual(got[0], wantPersist) {
		t.Fatalf("got %+v, want %+v", got[0], wantPersist)
	}
	want := &ProposalResult{Accepted: true, Index: last + 1, Term: 2, Leader: 1}
	if !reflect.DeepEqual(got[1], want) {
		t.Fatalf("got %+v, want %+v", got[1], want)
	}
	e := n.persistent.log.fromIndex(last + 1)
	if len(e) != 1 || !bytes.Equal(e[0].Data, []byte("x")) || e[0].Term != 2 {
		t.Fatalf("log tail = %+v", e)
	}
	for i, p := range n.peers {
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
	first := n.step(&Propose{Data: []byte("a")})[1].(*ProposalResult)
	second := n.step(&Propose{Data: []byte("b")})[1].(*ProposalResult)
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
	res := n.step(&Propose{Data: []byte("x")})[1].(*ProposalResult)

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

	res := got[1].(*ProposalResult)
	want := &Commit{Index: res.Index}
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
