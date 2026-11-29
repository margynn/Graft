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

// acknowledge records a valid confirmation from a known peer. Delayed or
// duplicate successes must never undo confirmed progress.
func (l *leader) acknowledge(from NodeID, index Index) {
	l.matchIndex[from] = max(l.matchIndex[from], index)
	l.nextIndex[from] = max(l.nextIndex[from], l.matchIndex[from]+1)
}

// backoff reduces the next index of a known peer, without crossing its confirmed
// prefix. The current nextIndex must be >= 1. It reports whether progress changed.
func (l *leader) backoff(from NodeID) bool {
	next := l.nextIndex[from]
	retry := max(next-1, l.matchIndex[from]+1)
	if retry == next {
		return false
	}
	l.nextIndex[from] = retry
	return true
}

func (*follower) kind() Role     { return RoleFollower }
func (*preCandidate) kind() Role { return RolePreCandidate }
func (*candidate) kind() Role    { return RoleCandidate }
func (*leader) kind() Role       { return RoleLeader }
