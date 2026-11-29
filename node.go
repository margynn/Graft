package graft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
)

// NodeID identifies a node. Chosen by the caller; must never be reused in a cluster.
type NodeID uint64

// None is the zero NodeID: no vote, no known leader.
const None NodeID = 0

// ElectionTicks is the base election timeout, randomized in [ElectionTicks, 2*ElectionTicks).
// One tick is one leader heartbeat interval; the I/O layer maps it to a real duration.
const ElectionTicks = 10

// Errors returned by NewNode.
var (
	ErrInvalidID    = errors.New("graft: invalid node id")
	ErrInvalidPeers = errors.New("graft: invalid peers")
)

// Node is a Raft node. Not safe for concurrent use.
type Node struct {
	s *nodeState
}

// NewNode returns a follower at term 0. peers lists the other cluster members (id
// excluded). seed makes the randomized election timeouts deterministic.
func NewNode(id NodeID, peers []NodeID, seed uint64) (*Node, error) {
	if id == None {
		return nil, fmt.Errorf("%w: %d is reserved (None)", ErrInvalidID, id)
	}
	seen := map[NodeID]bool{id: true}
	for _, p := range peers {
		if p == None || seen[p] {
			return nil, fmt.Errorf("%w: %d is None, self or duplicated", ErrInvalidPeers, p)
		}
		seen[p] = true
	}
	return &Node{s: newNodeState(id, slices.Clone(peers), seed)}, nil
}

// Step feeds one Input and returns the Outputs to perform. Every PersistState must be on
// stable storage before any Send that follows it; Steps may be batched (see Output).
func (n *Node) Step(in Input) []Output {
	return n.s.step(in)
}

// Role returns the current role.
func (n *Node) Role() Role {
	return n.s.role.kind()
}

// Term returns the current term.
func (n *Node) Term() Term {
	return n.s.persistent.currentTerm
}

// Leader returns the known leader of the current term, or None.
func (n *Node) Leader() NodeID {
	return n.s.lead
}

// nodeState is the state of a single Raft node (Figure 2).
type nodeState struct {
	rng             *rand.Rand
	role            role
	peers           []NodeID
	persistent      persistentState
	volatile        volatileState
	id              NodeID
	lead            NodeID
	elapsed         int // ticks since last election timer reset
	electionTimeout int // randomized at each reset (§5.2)
}

// persistentState is updated on stable storage before responding to RPCs (Figure 2).
type persistentState struct {
	log         []Entry // first index is 1
	currentTerm Term
	votedFor    NodeID
}

// volatileState is held in memory on all servers (Figure 2).
type volatileState struct {
	commitIndex Index
	lastApplied Index //nolint:unused // Figure 2; used by replication.
}

// newNodeState returns a follower at term 0. seed makes timeouts deterministic.
func newNodeState(id NodeID, peers []NodeID, seed uint64) *nodeState {
	n := &nodeState{
		id:    id,
		peers: peers,
		role:  &follower{},
		// Timing jitter, not security.
		rng: rand.New(rand.NewPCG(seed, uint64(id))), //nolint:gosec // see above
	}
	n.resetTimer()
	return n
}

func (n *nodeState) resetTimer() {
	n.elapsed = 0
	n.electionTimeout = ElectionTicks + n.rng.IntN(ElectionTicks)
}

func (n *nodeState) lastLogIndex() Index {
	if len(n.persistent.log) == 0 {
		return 0
	}
	return n.persistent.log[len(n.persistent.log)-1].Index
}

func (n *nodeState) lastLogTerm() Term {
	if len(n.persistent.log) == 0 {
		return 0
	}
	return n.persistent.log[len(n.persistent.log)-1].Term
}

// becomeFollower steps down to follower in term, following lead (may be None).
// The vote is kept if the term does not change.
func (n *nodeState) becomeFollower(term Term, lead NodeID) {
	if term != n.persistent.currentTerm {
		n.persistent.currentTerm = term
		n.persistent.votedFor = None
	}
	n.role = &follower{}
	n.lead = lead
	n.resetTimer()
}

// becomePreCandidate starts polling peers (thesis §9.6). Unlike becomeCandidate, term and
// vote are unchanged: nothing is persisted and the cluster is not disturbed.
func (n *nodeState) becomePreCandidate() {
	n.role = &preCandidate{granted: map[NodeID]struct{}{n.id: {}}}
	n.lead = None
	n.resetTimer()
}

// becomeCandidate starts a new election: increments term and votes for itself (§5.2).
func (n *nodeState) becomeCandidate() {
	n.role = &candidate{granted: map[NodeID]struct{}{n.id: {}}}
	n.persistent.currentTerm++
	n.persistent.votedFor = n.id
	n.lead = None
	n.resetTimer()
}

// becomeLeader takes leadership and initializes replication state (§5.3).
func (n *nodeState) becomeLeader() {
	l := &leader{
		nextIndex:    make(map[NodeID]Index, len(n.peers)),
		matchIndex:   make(map[NodeID]Index, len(n.peers)),
		recentActive: make(map[NodeID]struct{}, len(n.peers)),
	}
	for _, p := range n.peers {
		l.nextIndex[p] = n.lastLogIndex() + 1
		l.matchIndex[p] = 0
	}
	n.role = l
	n.lead = n.id
	n.elapsed = 0
}

// quorum is the majority size of the cluster, self included.
func (n *nodeState) quorum() int {
	return (len(n.peers)+1)/2 + 1
}

// checkQuorum reports whether a majority (self included) responded during the last
// window; if not, the leader steps down (CheckQuorum, thesis §6.2). Same term: nothing to
// persist, followers just stop receiving heartbeats and elect a new leader.
func (n *nodeState) checkQuorum(l *leader) bool {
	active := len(l.recentActive) + 1 // self
	if active < n.quorum() {
		n.becomeFollower(n.persistent.currentTerm, None) // same term: nothing to persist
		return false
	}
	clear(l.recentActive) // start a new window
	n.elapsed = 0
	return true
}
