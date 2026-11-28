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
	Term  uint64
	Index uint64
}

// Message is exchanged between nodes. Transport is the caller's job.
type Message struct {
	Entries  []Entry
	Type     MessageType
	From     uint64
	To       uint64
	Term     uint64
	LogTerm  uint64
	Index    uint64
	Commit   uint64
	Rejected bool
}
