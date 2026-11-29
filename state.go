package graft

// node is the state of a single Raft node (Figure 2).
type node struct {
	id         NodeID
	lead       NodeID
	peers      []NodeID
	role       role
	persistent persistentState
	volatile   volatileState //nolint:unused // Figure 2; used by replication.
}

// persistentState is updated on stable storage before responding to RPCs (Figure 2).
type persistentState struct {
	currentTerm Term
	votedFor    NodeID
	log         []Entry //nolint:unused // Figure 2, first index is 1; used by replication.
}

// volatileState is held in memory on all servers (Figure 2).
type volatileState struct { //nolint:unused // Figure 2; used by replication.
	commitIndex Index
	lastApplied Index
}

// role is a sum type: follower, candidate or leader.
//
//sumtype:decl
type role interface{ kind() Role }

type follower struct{}

type candidate struct {
	votes map[NodeID]bool
}

type leader struct {
	// Volatile state on leaders (reinitialized after election).
	nextIndex  map[NodeID]Index
	matchIndex map[NodeID]Index
}

func (*follower) kind() Role  { return RoleFollower }
func (*candidate) kind() Role { return RoleCandidate }
func (*leader) kind() Role    { return RoleLeader }

// Role returns the current role.
func (n *node) Role() Role { return n.role.kind() }

// becomeFollower steps down to follower in term, following lead (may be None).
func (n *node) becomeFollower(term Term, lead NodeID) {
	n.role = &follower{}
	n.persistent.currentTerm = term
	n.persistent.votedFor = None
	n.lead = lead
	// n.elapsed = 0
}

// becomeCandidate starts a new election: increments term and votes for itself (§5.2).
func (n *node) becomeCandidate() {
	n.role = &candidate{votes: map[NodeID]bool{n.id: true}}
	n.persistent.currentTerm++
	n.persistent.votedFor = n.id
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
