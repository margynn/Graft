package graft

// node is the state of a single Raft node (Figure 2).
type node struct {
	role  role
	peers []NodeID
	id    NodeID
	lead  NodeID

	// Persistent state (updated on stable storage before responding to RPCs).
	currentTerm Term
	votedFor    NodeID
	log         []Entry

	// Volatile state.
	commitIndex Index
	lastApplied Index
}

// role is a sealed sum type: follower, candidate or leader.
type role interface{ isRole() }

type follower struct{}

type candidate struct {
	votes map[NodeID]bool
}

type leader struct {
	// Volatile state on leaders (reinitialized after election).
	nextIndex  map[NodeID]Index
	matchIndex map[NodeID]Index
}

func (*follower) isRole()  {}
func (*candidate) isRole() {}
func (*leader) isRole()    {}

// Role returns the current role.
func (n *node) Role() Role {
	switch n.role.(type) {
	case *follower:
		return RoleFollower
	case *candidate:
		return RoleCandidate
	case *leader:
		return RoleLeader
	}
	return RoleFollower
}

// becomeFollower steps down to follower in term, following lead (may be None).
func (n *node) becomeFollower(term Term, lead NodeID) {
	n.role = &follower{}
	n.currentTerm = term
	n.votedFor = None
	n.lead = lead
	// n.elapsed = 0
}

// becomeCandidate starts a new election: increments term and votes for itself (§5.2).
func (n *node) becomeCandidate() {
	n.role = &candidate{votes: map[NodeID]bool{n.id: true}}
	n.currentTerm++
	n.votedFor = n.id
	n.lead = None
	// n.elapsed = 0
}

// becomeLeader takes leadership and initializes replication state (§5.3).
func (n *node) becomeLeader(lastIndex Index) {
	l := &leader{
		nextIndex:  make(map[NodeID]Index, len(n.peers)),
		matchIndex: make(map[NodeID]Index, len(n.peers)),
	}
	for _, p := range n.peers {
		l.nextIndex[p] = lastIndex + 1
		l.matchIndex[p] = 0
	}
	n.role = l
	n.lead = n.id
	// n.elapsed = 0
}
