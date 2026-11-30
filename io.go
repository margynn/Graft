package graft

// Inputs and outputs of Step. The node never performs I/O itself: the caller feeds
// Inputs and performs the returned Outputs.
//
// Contract: a Send must not leave before every PersistState emitted before it (in this
// Step or an earlier one) is on stable storage (Figure 2). Within that rule the caller is
// free to batch: call Step for several inputs, persist the latest PersistState once (one
// fsync), then perform all the Sends.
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

// Propose contains data sent to the cluster.
type Propose struct {
	Data []byte
}

func (*Tick) isInput()    {}
func (*Receive) isInput() {}
func (*Propose) isInput() {}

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

// Send delivers a message to a peer.
type Send struct{ Envelope }

// ProposalResult indicate the response from a proposal.
type ProposalResult struct {
	Accepted bool
	Index    Index
	Term     Term
	Leader   NodeID
}

func (*PersistState) isOutput()   {}
func (*Send) isOutput()           {}
func (*ProposalResult) isOutput() {}
