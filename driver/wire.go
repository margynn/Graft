package driver

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"slices"

	"github.com/margynn/graft"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func appendIntegrityChecksum(buf []byte) []byte {
	checksum := crc32.Checksum(buf, castagnoli)
	return binary.LittleEndian.AppendUint32(buf, checksum)
}

func verifyIntegrityChecksum(buf []byte) ([]byte, bool) {
	if len(buf) < 4 { // 32bits
		return nil, false
	}
	payload := buf[:len(buf)-4]
	expected := binary.LittleEndian.Uint32(buf[len(buf)-4:])
	actual := crc32.Checksum(payload, castagnoli)
	return buf[:len(buf)-4], actual == expected
}

// uvarint decodes a uint64 from the buffer and advances it past the consumed bytes.
// It panics if the buffer contains an invalid or incomplete varint.
func uvarint(b *[]byte) uint64 {
	d, n := binary.Uvarint(*b)
	if n <= 0 {
		panic("invalid")
	}
	*b = (*b)[n:]
	return d
}

// u8 decodes one byte and advances the buffer past it. It panics on an empty buffer.
func u8(b *[]byte) byte {
	v := (*b)[0]
	*b = (*b)[1:]
	return v
}

// boolean decodes a bool byte (0 or 1). It panics on any other value.
func boolean(b *[]byte) bool {
	switch u8(b) {
	case 0:
		return false
	case 1:
		return true
	default:
		panic("invalid boolean")
	}
}

func appendBool(b []byte, v bool) []byte {
	if v {
		return append(b, 1)
	}
	return append(b, 0)
}

func encodeEntries(entries []graft.Entry) []byte {
	// Wire format:
	//
	//	 entries = count:uvarint
	//           | entry:[count]

	b := make([]byte, 0, len(entries)*32)
	b = binary.AppendUvarint(b, uint64(len(entries)))
	for _, e := range entries {
		b = append(b, encodeEntry(e)...)
	}
	return b
}

func decodeEntries(b *[]byte) []graft.Entry {
	n := uvarint(b)
	if n > uint64(len(*b))/3 { // prevent large allocations
		panic("invalid entry count")
	}
	entries := make([]graft.Entry, 0, n)
	for range n {
		entries = append(entries, decodeEntry(b))
	}
	return entries
}

func encodeEntry(entry graft.Entry) []byte {
	// Wire format:
	//
	//   entry   = index:uvarint
	//           | term:uvarint
	//           | type:u8 (EntryType)
	//           | body
	//
	//   body by message type:
	//
	//      Noop:
	//          -
	//
	//      Propose:
	// 			len:uvarint
	//          data:[len]
	//
	//      Membership:
	//			-

	b := binary.AppendUvarint(nil, uint64(entry.Index))
	b = binary.AppendUvarint(b, uint64(entry.Term))
	b = append(b, byte(entry.Content.Type()))

	switch e := entry.Content.(type) {
	case graft.EntryNoop:
		// void
	case graft.EntryMembership:
		// not implemented yet
	case graft.EntryPropose:
		b = binary.AppendUvarint(b, uint64(len(e.Data)))
		b = append(b, e.Data...)
	}
	return b
}

func decodeEntry(b *[]byte) graft.Entry {
	index := uvarint(b)
	term := uvarint(b)
	entryType := graft.EntryType(u8(b))

	var content graft.EntryData

	switch entryType {
	case graft.EntryTypeNoop:
		content = graft.EntryNoop{}

	case graft.EntryTypeMembership:
		content = graft.EntryMembership{} // not yet implemented

	case graft.EntryTypePropose:
		dn := uvarint(b)
		if dn > uint64(len(*b)) {
			panic("invalid entry data length")
		}
		data := slices.Clone((*b)[:dn]) // owned: the input buffer may be reused
		*b = (*b)[dn:]
		content = graft.EntryPropose{Data: data}

	default:
		panic("invalid entry type")
	}

	return graft.Entry{
		Index:   graft.Index(index),
		Term:    graft.Term(term),
		Content: content,
	}
}

const (
	envelopeV1 = 1
	// maxEnvelopeSize bounds what DecodeEnvelope accepts, checked before decoding.
	maxEnvelopeSize = 64 << 20
)

func EncodeEnvelope(env graft.Envelope) []byte {
	// Wire format:
	//
	//   envelope = version:u8
	//           | type:u8 (MessageType)
	//           | from:uvarint
	//           | to:uvarint
	//           | body
	//           | crc32c:u32le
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
	//       entries (count:uvarint | entry[count], see encodeEntries)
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
	// CRC32C covers all preceding bytes.

	if env.Message == nil {
		panic("driver: encode envelope without message")
	}
	b := []byte{envelopeV1, byte(env.Message.Type())}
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
		b = append(b, encodeEntries(m.Entries)...)

	case *graft.AppendEntriesResponse:
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = appendBool(b, m.Success)
		b = binary.AppendUvarint(b, uint64(m.MatchIndex))
		b = binary.AppendUvarint(b, uint64(m.ConflictTerm))
		b = binary.AppendUvarint(b, uint64(m.ConflictIndex))

	case *graft.TimeoutNow:
		b = binary.AppendUvarint(b, uint64(m.Term))

	case *graft.InstallSnapshot:
		panic("not implemented")

	case *graft.InstallSnapshotResponse:
		panic("not implemented")

	default:
		panic(fmt.Sprintf("driver: encode unknown message %T", m))
	}

	return appendIntegrityChecksum(b)
}

func DecodeEnvelope(b []byte) (_ graft.Envelope, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("decode envelope: %v", r)
		}
	}()

	if len(b) > maxEnvelopeSize {
		return graft.Envelope{}, fmt.Errorf(
			"envelope of %d bytes exceeds %d",
			len(b),
			maxEnvelopeSize,
		)
	}
	b, ok := verifyIntegrityChecksum(b)
	if !ok {
		return graft.Envelope{}, errors.New("failed checksum")
	}

	version := u8(&b)
	if version != envelopeV1 {
		return graft.Envelope{}, errors.New("version mismatch")
	}

	msgType := graft.MessageType(u8(&b))
	from := uvarint(&b)
	to := uvarint(&b)

	var message graft.Message

	switch msgType {
	case graft.MsgRequestVote:
		term := uvarint(&b)
		lastLogIndex := uvarint(&b)
		lastLogTerm := uvarint(&b)
		message = &graft.RequestVote{
			Term:         graft.Term(term),
			LastLogIndex: graft.Index(lastLogIndex),
			LastLogTerm:  graft.Term(lastLogTerm),
		}

	case graft.MsgRequestVoteResponse:
		term := uvarint(&b)
		voteGranted := boolean(&b)
		message = &graft.RequestVoteResponse{
			Term:        graft.Term(term),
			VoteGranted: voteGranted,
		}

	case graft.MsgPreVote:
		term := uvarint(&b)
		lastLogIndex := uvarint(&b)
		lastLogTerm := uvarint(&b)
		message = &graft.PreVote{
			Term:         graft.Term(term),
			LastLogIndex: graft.Index(lastLogIndex),
			LastLogTerm:  graft.Term(lastLogTerm),
		}

	case graft.MsgPreVoteResponse:
		term := uvarint(&b)
		voteGranted := boolean(&b)
		message = &graft.PreVoteResponse{
			Term:        graft.Term(term),
			VoteGranted: voteGranted,
		}

	case graft.MsgAppendEntries:
		term := uvarint(&b)
		prevLogIndex := uvarint(&b)
		prevLogTerm := uvarint(&b)
		leaderCommit := uvarint(&b)
		entries := decodeEntries(&b)
		message = &graft.AppendEntries{
			Term:         graft.Term(term),
			PrevLogIndex: graft.Index(prevLogIndex),
			PrevLogTerm:  graft.Term(prevLogTerm),
			LeaderCommit: graft.Index(leaderCommit),
			Entries:      entries,
		}

	case graft.MsgAppendEntriesResponse:
		term := uvarint(&b)
		success := boolean(&b)
		matchIndex := uvarint(&b)
		conflictTerm := uvarint(&b)
		conflictIndex := uvarint(&b)
		message = &graft.AppendEntriesResponse{
			Term:          graft.Term(term),
			Success:       success,
			MatchIndex:    graft.Index(matchIndex),
			ConflictTerm:  graft.Term(conflictTerm),
			ConflictIndex: graft.Index(conflictIndex),
		}

	case graft.MsgTimeoutNow:
		term := uvarint(&b)
		message = &graft.TimeoutNow{Term: graft.Term(term)}

	default: // MsgInvalid or unknown
		return graft.Envelope{}, fmt.Errorf("unknown message type %d", msgType)
	}

	if len(b) != 0 {
		return graft.Envelope{}, errors.New("trailing bytes")
	}

	return graft.Envelope{
		Message: message,
		From:    graft.NodeID(from),
		To:      graft.NodeID(to),
	}, nil
}

// snapshotChunk carries Data at Offset of the snapshot at Msg's LastIncludedIndex.
type snapshotChunk struct {
	Msg    graft.Envelope // the core's *InstallSnapshot, untouched
	Offset uint64
	Data   []byte
	Done   bool
}

// snapshotAck tells the leader the follower holds every byte below Offset.
type snapshotAck struct {
	Index  graft.Index // snapshot being transferred
	Offset uint64      // next expected byte
}
