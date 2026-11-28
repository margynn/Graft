package graft

// Term is a Raft election term (§5.1).
type Term uint64

// Index is a position in the replicated log (§5.3).
type Index uint64

// NodeID identifies a node. Chosen by the caller; must never be reused in a cluster.
type NodeID uint64

// None is the zero NodeID: no vote, no known leader.
const None NodeID = 0

// Role is the public view of a node's role (§5.1).
type Role uint8

const (
	RoleFollower Role = iota
	RoleCandidate
	RoleLeader
)

func (r Role) String() string {
	switch r {
	case RoleFollower:
		return "follower"
	case RoleCandidate:
		return "candidate"
	case RoleLeader:
		return "leader"
	default:
		panic("unknown role")
	}
}
