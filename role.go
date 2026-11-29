package graft

// Role is the public view of a node's role (§5.1).
type Role uint8

const (
	RoleFollower Role = iota
	RolePreCandidate
	RoleCandidate
	RoleLeader
)

func (r Role) String() string {
	switch r {
	case RoleFollower:
		return "follower"
	case RolePreCandidate:
		return "pre_candidate"
	case RoleCandidate:
		return "candidate"
	case RoleLeader:
		return "leader"
	default:
		panic("unknown role")
	}
}

// role is a sum type: follower, candidate or leader.
//
//sumtype:decl
type role interface {
	kind() Role
}

type follower struct{}

type candidate struct {
	granted map[NodeID]struct{} // voters who granted us their vote, self included
}

type preCandidate struct {
	granted map[NodeID]struct{} // voters who granted us their vote, self included
}

type leader struct {
	// Volatile state on leaders (reinitialized after election).
	nextIndex    map[NodeID]Index
	matchIndex   map[NodeID]Index
	recentActive map[NodeID]struct{}
}

func (*follower) kind() Role     { return RoleFollower }
func (*preCandidate) kind() Role { return RolePreCandidate }
func (*candidate) kind() Role    { return RoleCandidate }
func (*leader) kind() Role       { return RoleLeader }
