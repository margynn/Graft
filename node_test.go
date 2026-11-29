package graft

import "testing"

func TestTransitions(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, []NodeID{2, 3}, 0)

	n.becomeCandidate()
	c, ok := n.role.(*candidate)
	if !ok || n.persistent.currentTerm != 1 || n.persistent.votedFor != 1 || len(c.granted) != 1 {
		t.Fatalf("candidate: role=%s term=%d", n.Role(), n.persistent.currentTerm)
	}

	n.becomeLeader()
	l, ok := n.role.(*leader)
	if !ok || n.lead != 1 || l.nextIndex[2] != 1 || l.matchIndex[3] != 0 {
		t.Fatalf("leader: role=%s lead=%d", n.Role(), n.lead)
	}

	n.becomeFollower(1, 2) // same term: vote kept
	if n.Role() != RoleFollower || n.lead != 2 || n.persistent.votedFor != 1 {
		t.Fatalf("follower same term: vote=%d", n.persistent.votedFor)
	}

	n.becomeFollower(3, 2) // new term: vote reset
	if n.persistent.currentTerm != 3 || n.persistent.votedFor != None {
		t.Fatalf(
			"follower new term: term=%d vote=%d",
			n.persistent.currentTerm,
			n.persistent.votedFor,
		)
	}
}
