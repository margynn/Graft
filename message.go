package graft

// Term is a Raft election term (§5.1).
type Term uint64

// Index is a position in the replicated log (§5.3).
type Index uint64

// Entry is a single log entry.
type Entry struct {
	Data  []byte
	Term  Term
	Index Index
}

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
	// v2, kept for reference:
	// MsgInstallSnapshot         // §7
	// MsgInstallSnapshotResponse
	// MsgTimeoutNow              // thesis §3.10, leadership transfer.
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
	default:
		panic("unknown message type")
	}
}

// Payload is the content of a Message: one of the Raft RPCs or their responses.
// Sealed sum type; encoders switch on Type().
//
//sumtype:decl
type Payload interface {
	Type() MessageType
	// term is used for the higher-term rule (§5.1).
	term() Term
	isPayload()
}

// Message is a Payload addressed from one node to another. Built by the node; the
// transport delivers it unchanged to To, where it is fed back as a Receive input.
// If the transport authenticates peers, it should check From against the sender.
type Message struct {
	Payload Payload
	From    NodeID
	To      NodeID
}

// RequestVote is sent by a candidate (Message.From) to gather votes (§5.2).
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

// PreVote is sent by a candidate (Message.From) to ask whether a vote would be granted, without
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

// AppendEntries is sent by the leader (Message.From) to replicate entries; also a
// heartbeat (§5.3).
type AppendEntries struct {
	Entries      []Entry
	Term         Term
	PrevLogIndex Index
	PrevLogTerm  Term
	LeaderCommit Index
}

// AppendEntriesResponse answers AppendEntries.
// MatchIndex is not in Figure 2: it tells the leader which index was acknowledged,
// since responses may be reordered or duplicated.
type AppendEntriesResponse struct {
	Term       Term
	MatchIndex Index
	Success    bool
}

func (*RequestVote) Type() MessageType           { return MsgRequestVote }
func (*RequestVoteResponse) Type() MessageType   { return MsgRequestVoteResponse }
func (*PreVote) Type() MessageType               { return MsgPreVote }
func (*PreVoteResponse) Type() MessageType       { return MsgPreVoteResponse }
func (*AppendEntries) Type() MessageType         { return MsgAppendEntries }
func (*AppendEntriesResponse) Type() MessageType { return MsgAppendEntriesResponse }

func (*RequestVote) isPayload()           {}
func (*RequestVoteResponse) isPayload()   {}
func (*PreVote) isPayload()               {}
func (*PreVoteResponse) isPayload()       {}
func (*AppendEntries) isPayload()         {}
func (*AppendEntriesResponse) isPayload() {}

func (m *RequestVote) term() Term           { return m.Term }
func (m *RequestVoteResponse) term() Term   { return m.Term }
func (m *AppendEntries) term() Term         { return m.Term }
func (m *AppendEntriesResponse) term() Term { return m.Term }

// PreVote terms are prospective and never cause a step-down (thesis §9.6).
func (*PreVote) term() Term         { return 0 }
func (*PreVoteResponse) term() Term { return 0 }
