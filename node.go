// Package graft is an I/O-free implementation of the Raft consensus algorithm.
//
// The caller drives the Node: it feeds time (Tick), network input (Step) and
// client proposals (Propose), then performs the work described by Ready.
package graft

// Node is a single Raft peer. It is not safe for concurrent use.
type Node interface {
	// Tick advances the logical clock by one tick.
	Tick()
	// Step feeds a message received from a peer.
	Step(m Message) error
	// Propose appends data to the log. Only succeeds on the leader.
	Propose(data []byte) error
	// HasReady reports whether Ready has pending work.
	HasReady() bool
	// Ready returns the pending work for the caller.
	Ready() Ready
	// Advance acknowledges that the last Ready has been processed.
	Advance()
}
