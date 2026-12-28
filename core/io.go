package core

// Inputs and outputs of Step. The node never performs I/O itself: the caller feeds
// Inputs and performs the returned Outputs.
//
// Contract: a Send must not leave before every PersistState and PersistEntries emitted
// before it (in this Step or an earlier one) is on stable storage (Figure 2). Within that
// rule the caller is free to batch: call Step for several inputs, persist the latest
// PersistState and every PersistEntries in order (one fsync), then perform all the Sends.
//
// Input and Output are sealed sum types: the unexported marker method prevents other
// packages from adding variants.

// ---- Inputs ----

// Input is something that happened to the node.
//
//sumtype:decl
type Input interface {
	isInput()
}

// Tick is one unit of logical time (one heartbeat interval).
type Tick struct{}

// Receive delivers a message from a peer.
type Receive struct {
	Envelope
}

// Propose contains data sent to the cluster. Data must not be empty: an entry with empty
// Data is a leader no-op, which the state machine skips.
type Propose struct {
	ID   uint64
	Data []byte
}

// ReadIndex asks the leader for a linearizable read index (thesis §6.4): once leadership
// is confirmed by a quorum, the caller can serve the read after applying up to that index.
type ReadIndex struct {
	ID uint64
}

// TransferLeadership asks the leader to hand over to To (thesis §3.10).
type TransferLeadership struct {
	To NodeID
}

// Snapshotted answers a Snapshot. On Success, the state machine is durable as a snapshot
// up to Index, at most the caller's last applied index: the log is compacted up to it.
// On failure, Index is ignored and the node asks again once more entries are committed.
type Snapshotted struct {
	Index   Index
	Success bool
}

// Restored answers the Restore in flight (one at a time), with its Index. On Success, the
// state machine holds the snapshot at Index: the log adopts it and the leader is answered.
// On failure, the node drops it and waits for the leader to send InstallSnapshot again.
type Restored struct {
	Index   Index
	Success bool
}

// AddMember asks the leader to add Node as a learner; it is promoted to voter once
// caught up. Answered with Result.
type AddMember struct {
	ID   uint64
	Node NodeID
}

// RemoveMember asks the leader to remove Node from the cluster configuration.
// Answered with Result.
type RemoveMember struct {
	ID   uint64
	Node NodeID
}

func (*Tick) isInput()               {}
func (*Receive) isInput()            {}
func (*Propose) isInput()            {}
func (*ReadIndex) isInput()          {}
func (*TransferLeadership) isInput() {}
func (*Snapshotted) isInput()        {}
func (*Restored) isInput()           {}
func (*AddMember) isInput()          {}
func (*RemoveMember) isInput()       {}

// ---- Outputs ----

// Output is an effect the caller must perform.
//
//sumtype:decl
type Output interface {
	isOutput()
}

// Config is the cluster membership: voting members and non-voting learners.
type Config struct {
	Voters   []NodeID
	Learners []NodeID
}

// Persist is the persistent state changed by one Step (Figure 2). It must be stable
// before any Send or Commit of that Step. At most one, first in Outputs.
type Persist struct {
	Term          Term
	VotedFor      NodeID
	SnapshotIndex Index
	SnapshotTerm  Term
	Config        Config
	Entries       []Entry // replaces the log from Entries[0].Index on; nil if unchanged
}

// Commit reports that the log is committed up to Index; emitted when it advances.
// Entries holds the newly committed entries (previous Commit, Index], in order. The caller
// applies them to its state machine once every Persist* emitted before this Commit is
// stable, and tracks what it applied (lastApplied, Figure 2). Entries is owned by the caller.
type Commit struct {
	Index   Index
	Entries []Entry
}

// Send delivers a message to a peer.
type Send struct {
	Envelope
}

// Result indicate the response from a proposal. When not Accepted, Leader is the
// known leader to redirect to (None if unknown); Leader equal to the node that rejected
// means the leader itself rejected the proposal (empty Data).
type Result struct {
	ID     uint64
	Index  Index
	Term   Term
	Leader NodeID
}

// Accepted reports whether the proposal was appended to the log.
func (r *Result) Accepted() bool { return r.Index != 0 }

// Snapshot asks the caller to snapshot its state machine, emitted once the log exceeds
// the threshold (see WithSnapshotThreshold). At most one is in flight: the caller must
// answer with Snapshotted, success or not.
type Snapshot struct{}

// Restore asks the caller to replace its state machine with the snapshot at Index,
// fetched from From (a hint: the leader that sent InstallSnapshot). At most one is in
// flight: the caller must answer with Restored, success or not.
type Restore struct {
	From  NodeID
	Index Index
}

func (*Persist) isOutput()  {}
func (*Commit) isOutput()   {}
func (*Send) isOutput()     {}
func (*Result) isOutput()   {}
func (*Snapshot) isOutput() {}
func (*Restore) isOutput()  {}
