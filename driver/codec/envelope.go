package codec

import (
	"encoding/binary"
	"fmt"

	"github.com/margynn/graft/core"
)

// messageType identifies a message on the wire. Append only, never reorder or reuse.
type messageType uint8

const (
	msgInvalid messageType = iota
	msgRequestVote
	msgRequestVoteResponse
	msgPreVote
	msgPreVoteResponse
	msgAppendEntries
	msgAppendEntriesResponse
	msgTimeoutNow
	msgInstallSnapshot
	msgInstallSnapshotResponse
)

func messageTag(m core.Message) messageType {
	switch m.(type) {
	case *core.RequestVote:
		return msgRequestVote
	case *core.RequestVoteResponse:
		return msgRequestVoteResponse
	case *core.PreVote:
		return msgPreVote
	case *core.PreVoteResponse:
		return msgPreVoteResponse
	case *core.AppendEntries:
		return msgAppendEntries
	case *core.AppendEntriesResponse:
		return msgAppendEntriesResponse
	case *core.TimeoutNow:
		return msgTimeoutNow
	case *core.InstallSnapshot:
		return msgInstallSnapshot
	case *core.InstallSnapshotResponse:
		return msgInstallSnapshotResponse
	default:
		panic(fmt.Sprintf("codec: encode unknown message %T", m))
	}
}

// Envelope carries a core message.
type Envelope struct{ core.Envelope }

// appendEnvelope appends env, without checksum.
func appendEnvelope(b []byte, env core.Envelope) []byte {
	// Wire format:
	//
	//   envelope = type:u8 (MessageType)
	//            | from:uvarint
	//            | to:uvarint
	//            | body
	//
	//   bool = u8 (0 = false, 1 = true)
	//
	//   body by message type:
	//
	//     RequestVote / PreVote
	//       term:uvarint
	//       lastLogIndex:uvarint
	//       lastLogTerm:uvarint
	//
	//     RequestVoteResponse / PreVoteResponse
	//       term:uvarint
	//       voteGranted:bool
	//
	//     AppendEntries
	//       term:uvarint
	//       prevLogIndex:uvarint
	//       prevLogTerm:uvarint
	//       leaderCommit:uvarint
	//       entries (see appendEntries)
	//       readSeq:uvarint
	//
	//     AppendEntriesResponse
	//       term:uvarint
	//       success:bool
	//       matchIndex:uvarint
	//       conflictTerm:uvarint
	//       conflictIndex:uvarint
	//       readSeq:uvarint
	//
	//     TimeoutNow
	//       term:uvarint
	//
	//     InstallSnapshot
	//       term:uvarint
	//       leaderID:uvarint
	//       lastIncludedIndex:uvarint
	//       lastIncludedTerm:uvarint
	//       config (see appendConfig)
	//
	//     InstallSnapshotResponse
	//       term:uvarint
	//       lastIncludedIndex:uvarint

	if env.Message == nil {
		panic("codec: encode envelope without message")
	}
	b = append(b, byte(messageTag(env.Message)))
	b = binary.AppendUvarint(b, uint64(env.From))
	b = binary.AppendUvarint(b, uint64(env.To))

	switch m := env.Message.(type) {
	case *core.RequestVote:
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = binary.AppendUvarint(b, uint64(m.LastLogIndex))
		b = binary.AppendUvarint(b, uint64(m.LastLogTerm))

	case *core.RequestVoteResponse:
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = appendBool(b, m.VoteGranted)

	case *core.PreVote:
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = binary.AppendUvarint(b, uint64(m.LastLogIndex))
		b = binary.AppendUvarint(b, uint64(m.LastLogTerm))

	case *core.PreVoteResponse:
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = appendBool(b, m.VoteGranted)

	case *core.AppendEntries:
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = binary.AppendUvarint(b, uint64(m.PrevLogIndex))
		b = binary.AppendUvarint(b, uint64(m.PrevLogTerm))
		b = binary.AppendUvarint(b, uint64(m.LeaderCommit))
		b = appendEntries(b, m.Entries)
		b = binary.AppendUvarint(b, uint64(m.ReadSeq))

	case *core.AppendEntriesResponse:
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = appendBool(b, m.Success)
		b = binary.AppendUvarint(b, uint64(m.MatchIndex))
		b = binary.AppendUvarint(b, uint64(m.ConflictTerm))
		b = binary.AppendUvarint(b, uint64(m.ConflictIndex))
		b = binary.AppendUvarint(b, uint64(m.ReadSeq))

	case *core.TimeoutNow:
		b = binary.AppendUvarint(b, uint64(m.Term))

	case *core.InstallSnapshot:
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = binary.AppendUvarint(b, uint64(m.LeaderID))
		b = binary.AppendUvarint(b, uint64(m.LastIncludedIndex))
		b = binary.AppendUvarint(b, uint64(m.LastIncludedTerm))
		b = appendConfig(b, m.Config)

	case *core.InstallSnapshotResponse:
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = binary.AppendUvarint(b, uint64(m.LastIncludedIndex))

	default:
		panic(fmt.Sprintf("codec: encode unknown message %T", m))
	}
	return b
}

// decodeEnvelope decodes an envelope (see appendEnvelope) and advances b past it. It
// panics on invalid input.
func decodeEnvelope(b *[]byte) core.Envelope {
	msgType := messageType(u8(b))
	from := uvarint(b)
	to := uvarint(b)

	var message core.Message
	switch msgType {
	case msgRequestVote:
		term := uvarint(b)
		lastLogIndex := uvarint(b)
		lastLogTerm := uvarint(b)
		message = &core.RequestVote{
			Term:         core.Term(term),
			LastLogIndex: core.Index(lastLogIndex),
			LastLogTerm:  core.Term(lastLogTerm),
		}

	case msgRequestVoteResponse:
		term := uvarint(b)
		voteGranted := boolean(b)
		message = &core.RequestVoteResponse{
			Term:        core.Term(term),
			VoteGranted: voteGranted,
		}

	case msgPreVote:
		term := uvarint(b)
		lastLogIndex := uvarint(b)
		lastLogTerm := uvarint(b)
		message = &core.PreVote{
			Term:         core.Term(term),
			LastLogIndex: core.Index(lastLogIndex),
			LastLogTerm:  core.Term(lastLogTerm),
		}

	case msgPreVoteResponse:
		term := uvarint(b)
		voteGranted := boolean(b)
		message = &core.PreVoteResponse{
			Term:        core.Term(term),
			VoteGranted: voteGranted,
		}

	case msgAppendEntries:
		term := uvarint(b)
		prevLogIndex := uvarint(b)
		prevLogTerm := uvarint(b)
		leaderCommit := uvarint(b)
		entries := decodeEntries(b)
		readSeq := uvarint(b)
		message = &core.AppendEntries{
			Term:         core.Term(term),
			PrevLogIndex: core.Index(prevLogIndex),
			PrevLogTerm:  core.Term(prevLogTerm),
			LeaderCommit: core.Index(leaderCommit),
			Entries:      entries,
			ReadSeq:      readSeq,
		}

	case msgAppendEntriesResponse:
		term := uvarint(b)
		success := boolean(b)
		matchIndex := uvarint(b)
		conflictTerm := uvarint(b)
		conflictIndex := uvarint(b)
		readSeq := uvarint(b)
		message = &core.AppendEntriesResponse{
			Term:          core.Term(term),
			Success:       success,
			MatchIndex:    core.Index(matchIndex),
			ConflictTerm:  core.Term(conflictTerm),
			ConflictIndex: core.Index(conflictIndex),
			ReadSeq:       readSeq,
		}

	case msgTimeoutNow:
		term := uvarint(b)
		message = &core.TimeoutNow{Term: core.Term(term)}

	case msgInstallSnapshot:
		term := uvarint(b)
		leaderID := uvarint(b)
		lastIncludedIndex := uvarint(b)
		lastIncludedTerm := uvarint(b)
		config := decodeConfig(b)
		message = &core.InstallSnapshot{
			Term:              core.Term(term),
			LeaderID:          core.NodeID(leaderID),
			LastIncludedIndex: core.Index(lastIncludedIndex),
			LastIncludedTerm:  core.Term(lastIncludedTerm),
			Config:            config,
		}

	case msgInstallSnapshotResponse:
		term := uvarint(b)
		lastIncludedIndex := uvarint(b)
		message = &core.InstallSnapshotResponse{
			Term:              core.Term(term),
			LastIncludedIndex: core.Index(lastIncludedIndex),
		}

	default: // msgInvalid or unknown
		panic(fmt.Sprintf("unknown message type %d", msgType))
	}

	return core.Envelope{
		Message: message,
		From:    core.NodeID(from),
		To:      core.NodeID(to),
	}
}
