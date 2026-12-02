package graft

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
type Receive struct{ Envelope }

// Propose contains data sent to the cluster. Data must not be empty: an entry with empty
// Data is a leader no-op, which the state machine skips.
type Propose struct {
	Data []byte
}

// TransferLeadership asks the leader to hand over to To (thesis §3.10).
type TransferLeadership struct {
	To NodeID
}

func (*Tick) isInput()               {}
func (*Receive) isInput()            {}
func (*Propose) isInput()            {}
func (*TransferLeadership) isInput() {}

// ---- Outputs ----

// Output is an effect the caller must perform.
//
//sumtype:decl
type Output interface {
	isOutput()
}

// PersistState saves currentTerm and votedFor. It must be on stable storage before any
// Send that follows it (Figure 2). A later PersistState supersedes an earlier one.
type PersistState struct {
	Term     Term
	VotedFor NodeID
}

// PersistEntries overwrites the stored log from Entries[0].Index on: drop the old suffix,
// write these. Like PersistState, it must be on stable storage before any Send that
// follows it. Unlike PersistState, none can be skipped: apply them all, in order.
// Reapplying one is harmless. Entries is owned by the caller.
type PersistEntries struct {
	Entries []Entry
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

// ProposalResult indicate the response from a proposal. When not Accepted, Leader is the
// known leader to redirect to (None if unknown); Leader equal to the node that rejected
// means the leader itself rejected the proposal (empty Data).
type ProposalResult struct {
	Accepted bool
	Transfer bool
	Index    Index
	Term     Term
	Leader   NodeID
}

func (*PersistState) isOutput()   {}
func (*PersistEntries) isOutput() {}
func (*Commit) isOutput()         {}
func (*Send) isOutput()           {}
func (*ProposalResult) isOutput() {}
