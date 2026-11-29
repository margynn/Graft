package graft

// Inputs and outputs of Step. The node never performs I/O itself: the caller feeds
// Inputs and performs the returned Outputs, in order, before the next Step.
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

func (*Tick) isInput() {}

// Receive delivers a message from a peer.
type Receive struct{ Envelope }

func (*Receive) isInput() {}

// ---- Outputs ----

// Output is an effect the caller must perform.
//
//sumtype:decl
type Output interface {
	isOutput()
}

// PersistState saves currentTerm and votedFor. It must be on stable storage before
// performing the outputs that follow it (Figure 2).
type PersistState struct {
	Term     Term
	VotedFor NodeID
}

func (*PersistState) isOutput() {}

// Send delivers a message to a peer.
type Send struct{ Envelope }

func (*Send) isOutput() {}
