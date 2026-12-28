package core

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
		return "unknown"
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
	transferee    NodeID // None if no transfer in progress
	transferTicks int
	nextIndex     map[NodeID]Index
	matchIndex    map[NodeID]Index
	recentActive  map[NodeID]struct{}
	readSeq       uint64
	pendingReads  []pendingRead
}

type pendingRead struct {
	id    uint64
	index Index
	seq   uint64
	acks  map[NodeID]struct{}
}

// acknowledge records a valid confirmation from a known peer. Delayed or
// duplicate successes must never undo confirmed progress.
func (l *leader) acknowledge(from NodeID, index Index) {
	l.matchIndex[from] = max(l.matchIndex[from], index)
	l.nextIndex[from] = max(l.nextIndex[from], l.matchIndex[from]+1)
}

// backoff moves the next index of a known peer back to hint (from retryIndex) after a
// rejection. The current nextIndex must be >= 1. It reports whether progress changed.
//
// hint comes from the network and may be stale or wrong, so it is clamped to
// [matchIndex+1, next-1]:
//   - at most next-1: a rejection only moves nextIndex back; only an ack advances it.
//     A delayed rejection of an older request (hint >= next) still steps back by one.
//   - at least matchIndex+1: never resend a prefix the peer already confirmed. This also
//     covers hint 0 (no hint), keeping nextIndex >= 1 for sendAppendEntries.
func (l *leader) backoff(from NodeID, hint Index) bool {
	next := l.nextIndex[from]
	retry := max(min(next-1, hint), l.matchIndex[from]+1)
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
