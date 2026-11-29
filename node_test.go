package graft

import "testing"

func TestTransitions(t *testing.T) {
	t.Parallel()

	n := &nodeState{id: 1, peers: []NodeID{2, 3}, role: &follower{}}

	n.becomeCandidate()
	c, ok := n.role.(*candidate)
	if !ok || n.persistent.currentTerm != 1 || n.persistent.votedFor != 1 || !c.votes[1] {
		t.Fatalf(
			"candidate: got role=%s term=%d vote=%d",
			n.Role(),
			n.persistent.currentTerm,
			n.persistent.votedFor,
		)
	}

	n.becomeLeader(5)
	l, ok := n.role.(*leader)
	if !ok || n.lead != 1 || l.nextIndex[2] != 6 || l.matchIndex[3] != 0 {
		t.Fatalf("leader: got role=%s lead=%d", n.Role(), n.lead)
	}

	n.becomeFollower(3, 2)
	if n.Role() != RoleFollower || n.persistent.currentTerm != 3 || n.lead != 2 ||
		n.persistent.votedFor != None {
		t.Fatalf(
			"follower: got role=%s term=%d lead=%d",
			n.Role(),
			n.persistent.currentTerm,
			n.lead,
		)
	}
}
