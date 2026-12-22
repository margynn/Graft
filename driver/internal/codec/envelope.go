package codec

import (
	"encoding/binary"
	"fmt"

	graft "github.com/margynn/graft/core"
)

// Envelope carries a core message.
type Envelope struct{ graft.Envelope }

// appendEnvelope appends env, without checksum.
func appendEnvelope(b []byte, env graft.Envelope) []byte {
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
	//
	//     AppendEntriesResponse
	//       term:uvarint
	//       success:bool
	//       matchIndex:uvarint
	//       conflictTerm:uvarint
	//       conflictIndex:uvarint
	//
	//     TimeoutNow
	//       term:uvarint
	//
	//     InstallSnapshot
	//       term:uvarint
	//       leaderID:uvarint
	//       lastIncludedIndex:uvarint
	//       lastIncludedTerm:uvarint
	//
	//     InstallSnapshotResponse
	//       term:uvarint
	//       lastIncludedIndex:uvarint

	if env.Message == nil {
		panic("codec: encode envelope without message")
	}
	b = append(b, byte(env.Message.Type()))
	b = binary.AppendUvarint(b, uint64(env.From))
	b = binary.AppendUvarint(b, uint64(env.To))

	switch m := env.Message.(type) {
	case *graft.RequestVote:
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = binary.AppendUvarint(b, uint64(m.LastLogIndex))
		b = binary.AppendUvarint(b, uint64(m.LastLogTerm))

	case *graft.RequestVoteResponse:
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = appendBool(b, m.VoteGranted)

	case *graft.PreVote:
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = binary.AppendUvarint(b, uint64(m.LastLogIndex))
		b = binary.AppendUvarint(b, uint64(m.LastLogTerm))

	case *graft.PreVoteResponse:
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = appendBool(b, m.VoteGranted)

	case *graft.AppendEntries:
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = binary.AppendUvarint(b, uint64(m.PrevLogIndex))
		b = binary.AppendUvarint(b, uint64(m.PrevLogTerm))
		b = binary.AppendUvarint(b, uint64(m.LeaderCommit))
		b = appendEntries(b, m.Entries)

	case *graft.AppendEntriesResponse:
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = appendBool(b, m.Success)
		b = binary.AppendUvarint(b, uint64(m.MatchIndex))
		b = binary.AppendUvarint(b, uint64(m.ConflictTerm))
		b = binary.AppendUvarint(b, uint64(m.ConflictIndex))

	case *graft.TimeoutNow:
		b = binary.AppendUvarint(b, uint64(m.Term))

	case *graft.InstallSnapshot:
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = binary.AppendUvarint(b, uint64(m.LeaderID))
		b = binary.AppendUvarint(b, uint64(m.LastIncludedIndex))
		b = binary.AppendUvarint(b, uint64(m.LastIncludedTerm))

	case *graft.InstallSnapshotResponse:
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = binary.AppendUvarint(b, uint64(m.LastIncludedIndex))

	default:
		panic(fmt.Sprintf("codec: encode unknown message %T", m))
	}
	return b
}

// decodeEnvelope decodes an envelope (see appendEnvelope) and advances b past it. It
// panics on invalid input.
func decodeEnvelope(b *[]byte) graft.Envelope {
	msgType := graft.MessageType(u8(b))
	from := uvarint(b)
	to := uvarint(b)

	var message graft.Message
	switch msgType {
	case graft.MsgRequestVote:
		term := uvarint(b)
		lastLogIndex := uvarint(b)
		lastLogTerm := uvarint(b)
		message = &graft.RequestVote{
			Term:         graft.Term(term),
			LastLogIndex: graft.Index(lastLogIndex),
			LastLogTerm:  graft.Term(lastLogTerm),
		}

	case graft.MsgRequestVoteResponse:
		term := uvarint(b)
		voteGranted := boolean(b)
		message = &graft.RequestVoteResponse{
			Term:        graft.Term(term),
			VoteGranted: voteGranted,
		}

	case graft.MsgPreVote:
		term := uvarint(b)
		lastLogIndex := uvarint(b)
		lastLogTerm := uvarint(b)
		message = &graft.PreVote{
			Term:         graft.Term(term),
			LastLogIndex: graft.Index(lastLogIndex),
			LastLogTerm:  graft.Term(lastLogTerm),
		}

	case graft.MsgPreVoteResponse:
		term := uvarint(b)
		voteGranted := boolean(b)
		message = &graft.PreVoteResponse{
			Term:        graft.Term(term),
			VoteGranted: voteGranted,
		}

	case graft.MsgAppendEntries:
		term := uvarint(b)
		prevLogIndex := uvarint(b)
		prevLogTerm := uvarint(b)
		leaderCommit := uvarint(b)
		entries := decodeEntries(b)
		message = &graft.AppendEntries{
			Term:         graft.Term(term),
			PrevLogIndex: graft.Index(prevLogIndex),
			PrevLogTerm:  graft.Term(prevLogTerm),
			LeaderCommit: graft.Index(leaderCommit),
			Entries:      entries,
		}

	case graft.MsgAppendEntriesResponse:
		term := uvarint(b)
		success := boolean(b)
		matchIndex := uvarint(b)
		conflictTerm := uvarint(b)
		conflictIndex := uvarint(b)
		message = &graft.AppendEntriesResponse{
			Term:          graft.Term(term),
			Success:       success,
			MatchIndex:    graft.Index(matchIndex),
			ConflictTerm:  graft.Term(conflictTerm),
			ConflictIndex: graft.Index(conflictIndex),
		}

	case graft.MsgTimeoutNow:
		term := uvarint(b)
		message = &graft.TimeoutNow{Term: graft.Term(term)}

	case graft.MsgInstallSnapshot:
		term := uvarint(b)
		leaderID := uvarint(b)
		lastIncludedIndex := uvarint(b)
		lastIncludedTerm := uvarint(b)
		message = &graft.InstallSnapshot{
			Term:              graft.Term(term),
			LeaderID:          graft.NodeID(leaderID),
			LastIncludedIndex: graft.Index(lastIncludedIndex),
			LastIncludedTerm:  graft.Term(lastIncludedTerm),
		}

	case graft.MsgInstallSnapshotResponse:
		term := uvarint(b)
		lastIncludedIndex := uvarint(b)
		message = &graft.InstallSnapshotResponse{
			Term:              graft.Term(term),
			LastIncludedIndex: graft.Index(lastIncludedIndex),
		}

	default: // MsgInvalid or unknown
		panic(fmt.Sprintf("unknown message type %d", msgType))
	}

	return graft.Envelope{
		Message: message,
		From:    graft.NodeID(from),
		To:      graft.NodeID(to),
	}
}
