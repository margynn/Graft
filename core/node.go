package core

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
	ErrInvalidID      = errors.New("graft: invalid node id")
	ErrInvalidPeers   = errors.New("graft: invalid peers")
	ErrInvalidEntries = errors.New("graft: invalid entries")
)

// Node is a Raft node. Not safe for concurrent use.
type Node struct {
	s *nodeState
}

// Option configures NewNode.
type Option func(*options)

type options struct {
	persist       Persist
	seed          uint64
	commit        Index
	maxBytePerMsg uint64
	snapshotBytes uint64
}

// WithSeed makes the randomized election timeouts deterministic. Default: 0.
func WithSeed(seed uint64) Option {
	return func(o *options) { o.seed = seed }
}

// WithState restores the last persisted Persist after a restart. Entries must start at
// index 1 and be contiguous. The slice is cloned.
func WithState(s *Persist) Option {
	return func(o *options) {
		if s == nil {
			return
		}
		p := *s
		p.Entries = slices.Clone(p.Entries)
		o.persist = p
	}
}

// WithAppliedIndex restores the state machine's last applied index after a restart. It is
// used as the commit floor (applied implies committed), so entries up to it are not
// committed again. It must not exceed the last restored entry.
func WithAppliedIndex(index Index) Option {
	return func(o *options) { o.commit = index }
}

// Limit the size of messages over the wire.
func WithMaxBytePerMsg(size uint64) Option {
	return func(o *options) { o.maxBytePerMsg = size }
}

// WithSnapshotThreshold emits Snapshot once the log holds more than bytes (see
// Status.LogBytes). Default: 0, never snapshot.
func WithSnapshotThreshold(bytes uint64) Option {
	return func(o *options) { o.snapshotBytes = bytes }
}

// const MaxBytesPerMsg = 32 << 10 // 32 Kib

// NewNode returns a follower. peers lists the other cluster members (id excluded).
// Without options, it starts at term 0 with an empty log.
func NewNode(id NodeID, opts ...Option) (*Node, error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	if err := validateConfig(id, o.persist.Config); err != nil {
		return nil, err
	}
	if err := o.validateRestore(); err != nil {
		return nil, err
	}
	return &Node{s: newNodeState(id, &o)}, nil
}

// validateConfig checks id is not None and Voters/Learners hold distinct non-None ids.
func validateConfig(id NodeID, cfg Config) error {
	if id == None {
		return fmt.Errorf("%w: %d is reserved (None)", ErrInvalidID, id)
	}
	seen := make(map[NodeID]bool, len(cfg.Voters)+len(cfg.Learners))
	for _, p := range cfg.Voters {
		if p == None || seen[p] {
			return fmt.Errorf("%w: %d is None or duplicated", ErrInvalidPeers, p)
		}
		seen[p] = true
	}
	for _, p := range cfg.Learners {
		if p == None || seen[p] {
			return fmt.Errorf("%w: %d is None or duplicated", ErrInvalidPeers, p)
		}
		seen[p] = true
	}
	return nil
}

// validateRestore checks the restored log is contiguous from 1, with terms non-decreasing
// and not above the hard state, and the commit index within it.
func (o *options) validateRestore() error {
	first := o.persist.SnapshotIndex + 1
	for i, e := range o.persist.Entries {
		if e.Index != first+Index(i) ||
			(i > 0 && e.Term < o.persist.Entries[i-1].Term) ||
			e.Term > o.persist.Term {
			return fmt.Errorf(
				"%w: entry %d (index %d, term %d)",
				ErrInvalidEntries,
				i,
				e.Index,
				e.Term,
			)
		}
	}
	if last := o.persist.SnapshotIndex + Index(len(o.persist.Entries)); o.commit > last {
		return fmt.Errorf("%w: commit %d beyond last entry %d", ErrInvalidEntries, o.commit, last)
	}
	return nil
}

// Step feeds one Input and returns the Outputs to perform. Every PersistState must be on
// stable storage before any Send that follows it; Steps may be batched (see Output).
func (n *Node) Step(in Input) []Output {
	return n.s.step(in)
}

// Status is a snapshot of the node's state, safe to share.
type Status struct {
	ID        NodeID
	Role      Role
	Leader    NodeID // local view, None if unknown
	Config    Config
	Term      Term
	Commit    Index
	LastIndex Index
	LogBytes  uint64
}

// Status returns a snapshot of the node's state.
func (n *Node) Status() Status {
	return Status{
		ID:        n.s.id,
		Role:      n.s.role.kind(),
		Leader:    n.s.lead,
		Config:    n.s.persistent.config,
		Term:      n.s.persistent.currentTerm,
		Commit:    n.s.volatile.commitIndex,
		LastIndex: n.s.persistent.log.lastIndex(),
		LogBytes:  n.s.persistent.log.size(),
	}
}

// nodeState is the state of a single Raft node (Figure 2).
type nodeState struct {
	id              NodeID
	lead            NodeID
	rng             *rand.Rand
	role            role
	members         membership
	persistent      persistentState
	volatile        volatileState
	elapsed         int // ticks since last election timer reset
	electionTimeout int // randomized at each reset (§5.2)
	maxBytePerMsg   uint64
	snapshotBytes   uint64 // log size that triggers a Snapshot; 0: never
}

// persistentState is updated on stable storage before responding to RPCs (Figure 2).
type persistentState struct {
	log         raftLog
	currentTerm Term
	votedFor    NodeID
	config      Config
}

// volatileState is held in memory on all servers (Figure 2). lastApplied is tracked by
// the caller, which applies entries on Commit.
type volatileState struct {
	commitIndex    Index
	isSnapshotting bool             // Snapshot emitted, waiting for Snapshotted
	restoring      *InstallSnapshot // Restore emitted, waiting for Restored; nil if none
}

// newNodeState returns a follower at term 0. seed makes timeouts deterministic.
// opts is only read.
func newNodeState(id NodeID, opts *options) *nodeState {
	var maxBytePerMsg uint64 = 32 << 10 // 32 Kib
	if opts.maxBytePerMsg != 0 {
		maxBytePerMsg = opts.maxBytePerMsg
	}
	n := &nodeState{
		id:      id,
		members: newMembership(opts.persist.Config),
		role:    &follower{},
		// Timing jitter, not security.
		rng: rand.New(rand.NewPCG(opts.seed, uint64(id))), //nolint:gosec // see above
		persistent: persistentState{
			log: raftLog{
				snapshotIndex: opts.persist.SnapshotIndex,
				snapshotTerm:  opts.persist.SnapshotTerm,
				entries:       opts.persist.Entries,
				written:       0,
			},
			currentTerm: opts.persist.Term,
			votedFor:    opts.persist.VotedFor,
			config:      opts.persist.Config,
		},
		volatile: volatileState{
			commitIndex:    max(opts.commit, opts.persist.SnapshotIndex),
			isSnapshotting: false,
			restoring:      nil,
		},
		lead:            None,
		elapsed:         0,
		electionTimeout: 0,
		maxBytePerMsg:   maxBytePerMsg,
		snapshotBytes:   opts.snapshotBytes,
	}
	n.rebuildMembers()
	n.resetTimer()
	return n
}

func (n *nodeState) resetTimer() {
	n.elapsed = 0
	n.electionTimeout = ElectionTicks + n.rng.IntN(ElectionTicks)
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
		transferee:    None,
		transferTicks: 0,
		nextIndex:     make(map[NodeID]Index, n.members.len()),
		matchIndex:    make(map[NodeID]Index, n.members.len()),
		recentActive:  make(map[NodeID]struct{}, n.members.len()),
		readSeq:       0,
		pendingReads:  make([]pendingRead, 0),
	}
	for p := range n.members.all() {
		if p == n.id {
			continue
		}
		l.nextIndex[p] = n.persistent.log.lastIndex() + 1
		l.matchIndex[p] = 0
	}
	n.role = l
	n.lead = n.id
	n.elapsed = 0
	// appends a no-op entry (§5.4.2, thesis §6.4): entries
	// from earlier terms commit only with a current-term entry. Without it, they would wait for
	// the next client proposal. The heartbeat replicates it, since nextIndex points to it.
	n.persistent.log.appendEntries([]Entry{{
		Content: EntryNoop{},
		Term:    n.persistent.currentTerm,
		Index:   n.persistent.log.lastIndex() + 1,
	}})
}

// quorum is the majority size of the voting cluster, self included.
func (n *nodeState) quorum() int {
	return n.members.voters.len()/2 + 1
}

// checkQuorum reports whether a majority (self included) responded during the last
// window; if not, the leader steps down (CheckQuorum, thesis §6.2). Same term: nothing to
// persist, followers just stop receiving heartbeats and elect a new leader.
func (n *nodeState) checkQuorum(l *leader) {
	active := len(l.recentActive) + 1 // self
	if active < n.quorum() {
		n.becomeFollower(n.persistent.currentTerm, None) // same term: nothing to persist
	}
	clear(l.recentActive) // start a new window
	n.elapsed = 0
}

// advanceCommit commits the highest eligible index replicated on a majority.
func (n *nodeState) advanceCommit() {
	l, ok := n.role.(*leader)
	if !ok {
		return
	}
	for index := n.persistent.log.lastIndex(); index > n.volatile.commitIndex; index-- {
		// Only a current-term entry can be committed by counting replicas: an older one on a
		// majority can still be overwritten by a leader with a later last term (§5.4.2,
		// Figure 8). Committing a current-term entry also commits its entire prefix.
		if n.persistent.log.termAt(index) != n.persistent.currentTerm {
			continue
		}
		count := 1 // The leader itself holds every entry in its log.
		for _, peer := range n.members.voters.all() {
			if l.matchIndex[peer] >= index {
				count++
			}
		}
		if count >= n.quorum() {
			n.volatile.commitIndex = index
			break // Descending traversal found the highest eligible index.
		}
	}
}

// replyingLeader returns the leader state if a response from a known peer belongs to
// our current leadership, and records the peer as active (CheckQuorum).
func (n *nodeState) replyingLeader(from NodeID, term Term) (*leader, bool) {
	l, ok := n.role.(*leader)
	if !ok || term != n.persistent.currentTerm {
		return nil, false // no longer leader, or late reply to an older leadership
	}
	if !n.members.contains(from) {
		return nil, false
	}
	if n.members.voters.contains(from) {
		l.recentActive[from] = struct{}{}
	}
	return l, true
}

// confirm records that from holds our log up to index. It ignores an index past our
// log rather than crash on a bad peer.
func (n *nodeState) confirm(l *leader, from NodeID, index Index) {
	// Ignore an invalid acknowledgement from a peer rather than crashing
	// the leader: a response cannot confirm entries absent from our log.
	if index > n.persistent.log.lastIndex() {
		return
	}
	l.acknowledge(from, index)
	n.maybePromoteLearner(l, from)
}

func (n *nodeState) rebuildMembers() {
	cfg := n.persistent.config
	for _, v := range slices.Backward(n.persistent.log.entries) {
		if c, ok := v.Content.(EntryConfig); ok {
			cfg = c.Config
			break
		}
	}
	n.members = newMembership(cfg)
	if l, ok := n.role.(*leader); ok {
		for p := range n.members.all() {
			if p != n.id && l.nextIndex[p] == 0 {
				l.nextIndex[p] = n.persistent.log.lastIndex() + 1
			}
		}
	}
}
