package graft

// HardState is the state that must be persisted before sending messages.
type HardState struct {
	Term   uint64
	Vote   uint64
	Commit uint64
}

// Ready is the batch of work the caller must perform, in order:
//  1. persist HardState and Entries,
//  2. send Messages,
//  3. apply CommittedEntries to the state machine,
//  4. call Node.Advance.
type Ready struct {
	Entries          []Entry
	CommittedEntries []Entry
	Messages         []Message
	HardState        HardState
}
