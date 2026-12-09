package graft

import (
	"fmt"
	"math"
)

// Term is a Raft election term (§5.1).
type Term uint64

// Index is a position in the replicated log (§5.3).
type Index uint64

// Entry is a single log entry.
type Entry struct {
	Index   Index
	Term    Term
	Content EntryData
}

type EntryType uint8

const (
	EntryInvalid EntryType = iota
	EntryTypeNoop
	EntryTypePropose
	EntryTypeMembership
)

// EntryData is the content of the log entry.
// Sealed sum type; encoders switch on Type().
//
//sumtype:decl
type EntryData interface {
	Type() EntryType
	isEntry()
}

type EntryNoop struct{}

type EntryPropose struct {
	Data []byte
}

type EntryMembership struct{}

func (EntryNoop) Type() EntryType       { return EntryTypeNoop }
func (EntryPropose) Type() EntryType    { return EntryTypePropose }
func (EntryMembership) Type() EntryType { return EntryTypeMembership }

func (EntryNoop) isEntry()       {}
func (EntryPropose) isEntry()    {}
func (EntryMembership) isEntry() {}

// String methods are for humans (logs, tests, debugging); the format may change.
// Propose data is opaque to the core: only its size is shown.

func (e Entry) String() string         { return fmt.Sprintf("%d@%d %v", e.Index, e.Term, e.Content) }
func (EntryNoop) String() string       { return "noop" }
func (e EntryPropose) String() string  { return fmt.Sprintf("propose(%dB)", len(e.Data)) }
func (EntryMembership) String() string { return "membership" }

// MessageType identifies a message on the wire. Values are part of the encoding
// contract: append only, never reorder or reuse.
type MessageType uint8

const (
	MsgInvalid MessageType = iota // zero value, never sent
	MsgRequestVote
	MsgRequestVoteResponse
	MsgPreVote
	MsgPreVoteResponse
	MsgAppendEntries
	MsgAppendEntriesResponse
	MsgTimeoutNow      // thesis §3.10, leadership transfer
	MsgInstallSnapshot // §7
	MsgInstallSnapshotResponse
)

func (t MessageType) String() string {
	switch t {
	case MsgInvalid:
		return "Invalid"
	case MsgRequestVote:
		return "RequestVote"
	case MsgRequestVoteResponse:
		return "RequestVoteResponse"
	case MsgPreVote:
		return "PreVote"
	case MsgPreVoteResponse:
		return "PreVoteResponse"
	case MsgAppendEntries:
		return "AppendEntries"
	case MsgAppendEntriesResponse:
		return "AppendEntriesResponse"
	case MsgTimeoutNow:
		return "TimeoutNow"
	case MsgInstallSnapshot:
		return "InstallSnapshot"
	case MsgInstallSnapshotResponse:
		return "InstallSnapshotResponse"
	default:
		return "unknown"
	}
}

// Message is the content exchanged between nodes: one of the Raft RPCs or their responses.
// Sealed sum type; encoders switch on Type().
//
//sumtype:decl
type Message interface {
	Type() MessageType
	// term is used for the higher-term rule (§5.1).
	term() Term
	isMessage()
}

// Envelope addresses a Message from one node to another (Envelope = routing, Message =
// content). Built by the node; the transport delivers it unchanged to To, where it is fed
// back as a Receive input. If the transport authenticates peers, it should check From
// against the sender.
type Envelope struct {
	Message Message
	From    NodeID
	To      NodeID
}

// RequestVote is sent by a candidate (Envelope.From) to gather votes (§5.2).
type RequestVote struct {
	Term         Term
	LastLogIndex Index
	LastLogTerm  Term
}

// RequestVoteResponse answers RequestVote.
type RequestVoteResponse struct {
	Term        Term
	VoteGranted bool
}

// PreVote is sent by a candidate (Envelope.From) to ask whether a vote would be granted, without
// incrementing the term (thesis §9.6).
// Term is the term the candidate would use (currentTerm + 1).
type PreVote struct {
	Term         Term
	LastLogIndex Index
	LastLogTerm  Term
}

// PreVoteResponse answers PreVote.
type PreVoteResponse struct {
	Term        Term
	VoteGranted bool
}

// Limit the size of AppendEntries messages over the wire.
const MaxBytesPerMsg = 32 << 10 // 32 Kib

// AppendEntries is sent by the leader (Envelope.From) to replicate entries; also a
// heartbeat (§5.3).
type AppendEntries struct {
	Entries      []Entry
	Term         Term
	PrevLogIndex Index
	PrevLogTerm  Term
	LeaderCommit Index
}

// hasContiguousEntries reports whether entries follow PrevLogIndex in order,
// without gaps, duplicates, or index overflow. Empty heartbeats are valid.
func (m *AppendEntries) hasContiguousEntries() bool {
	index := m.PrevLogIndex
	for _, entry := range m.Entries {
		if index == Index(math.MaxUint64) ||
			entry.Index != index+1 {
			return false
		}
		index = entry.Index
	}
	return true
}

// AppendEntriesResponse answers AppendEntries.
// MatchIndex is not in Figure 2: it tells the leader which index was acknowledged,
// since responses may be reordered or duplicated.
// ConflictIndex and ConflictTerm are not in Figure 2 either: on a log mismatch they let
// the leader skip a whole term per round trip (§5.3, end of section).
type AppendEntriesResponse struct {
	Term       Term
	Success    bool
	MatchIndex Index // on success: last index known to match the leader's log
	// On a log mismatch only, 0 otherwise. ConflictTerm is the follower's term at
	// PrevLogIndex (0 if its log is too short); ConflictIndex is the next nextIndex to
	// try: the first index of ConflictTerm, or lastIndex+1 if the log is too short.
	ConflictTerm  Term
	ConflictIndex Index
}

type TimeoutNow struct {
	Term Term
}

type InstallSnapshot struct {
	Term              Term
	LeaderID          NodeID
	LastIncludedIndex Index
	LastIncludedTerm  Term
	Offset            uint64
	Data              []byte
	Done              bool
}

type InstallSnapshotResponse struct {
	Term              Term
	LastIncludedIndex Index
}

func (*RequestVote) Type() MessageType             { return MsgRequestVote }
func (*RequestVoteResponse) Type() MessageType     { return MsgRequestVoteResponse }
func (*PreVote) Type() MessageType                 { return MsgPreVote }
func (*PreVoteResponse) Type() MessageType         { return MsgPreVoteResponse }
func (*AppendEntries) Type() MessageType           { return MsgAppendEntries }
func (*AppendEntriesResponse) Type() MessageType   { return MsgAppendEntriesResponse }
func (*TimeoutNow) Type() MessageType              { return MsgTimeoutNow }
func (*InstallSnapshot) Type() MessageType         { return MsgInstallSnapshot }
func (*InstallSnapshotResponse) Type() MessageType { return MsgInstallSnapshotResponse }

func (*RequestVote) isMessage()             {}
func (*RequestVoteResponse) isMessage()     {}
func (*PreVote) isMessage()                 {}
func (*PreVoteResponse) isMessage()         {}
func (*AppendEntries) isMessage()           {}
func (*AppendEntriesResponse) isMessage()   {}
func (*TimeoutNow) isMessage()              {}
func (*InstallSnapshot) isMessage()         {}
func (*InstallSnapshotResponse) isMessage() {}

func (m *RequestVote) term() Term             { return m.Term }
func (m *RequestVoteResponse) term() Term     { return m.Term }
func (m *AppendEntries) term() Term           { return m.Term }
func (m *AppendEntriesResponse) term() Term   { return m.Term }
func (m *TimeoutNow) term() Term              { return m.Term }
func (m *InstallSnapshot) term() Term         { return m.Term }
func (m *InstallSnapshotResponse) term() Term { return m.Term }

// PreVote terms are prospective and never cause a step-down (thesis §9.6).
func (*PreVote) term() Term { return 0 }

// A refusal carries the voter's term so a stale pre-candidate catches up; a grant
// carries the proposed term, which must not cause a step-down.
func (m *PreVoteResponse) term() Term {
	if m.VoteGranted {
		return 0
	}
	return m.Term
}
