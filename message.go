package graft

// MessageType identifies a Raft RPC or its response.
type MessageType uint8

const (
	MsgVote MessageType = iota
	MsgVoteResp
	MsgApp
	MsgAppResp
)

// Entry is a single log entry.
type Entry struct {
	Data  []byte
	Term  Term
	Index Index
}

// Message is exchanged between nodes. Transport is the caller's job.
type Message struct {
	Entries  []Entry
	Type     MessageType
	From     NodeID
	To       NodeID
	Term     Term
	LogTerm  Term
	Index    Index
	Commit   Index
	Rejected bool
}
