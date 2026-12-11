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

func verifyIntegrityChecksum(buf []byte) []byte {
	if len(buf) < 4 { // 32bits
		panic("no checksum")
	}
	payload := buf[:len(buf)-4]
	expected := binary.LittleEndian.Uint32(buf[len(buf)-4:])
	actual := crc32.Checksum(payload, castagnoli)
	if actual != expected {
		panic("invalid checksum")
	}
	return buf[:len(buf)-4]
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

// blob decodes a length-prefixed byte slice, owned (copied), and advances b past it.
func blob(b *[]byte) []byte {
	dn := uvarint(b)
	if dn > uint64(len(*b)) {
		panic("invalid entry data length")
	}
	data := slices.Clone((*b)[:dn]) // owned: the input buffer may be reused
	*b = (*b)[dn:]
	return data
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
	//   entries = count:uvarint
	//           | entry[count] (see encodeEntry)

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
	//   body by entry type:
	//
	//     Noop
	//       (empty)
	//
	//     Propose
	//       len:uvarint
	//       data:[len]
	//
	//     Membership
	//       (empty, not implemented yet)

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
		content = graft.EntryPropose{Data: blob(b)}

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
	// maxEnvelopeSize bounds what DecodeEnvelope and DecodeSnapshotChunk accept, checked
	// before decoding.
	maxEnvelopeSize = 64 << 20
)

// EncodeEnvelope encodes env for Transport.Send.
func EncodeEnvelope(env graft.Envelope) []byte {
	// Wire format:
	//
	//   envelope = header
	//            | crc32c:u32le
	//
	//   header   = type:u8 (MessageType)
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
	//       entries (see encodeEntries)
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
	//
	// CRC32C covers all preceding bytes.
	return appendIntegrityChecksum(appendEnvelope(nil, env))
}

// appendEnvelope appends env's header (see EncodeEnvelope), without checksum.
func appendEnvelope(b []byte, env graft.Envelope) []byte {
	if env.Message == nil {
		panic("driver: encode envelope without message")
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
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = binary.AppendUvarint(b, uint64(m.LeaderID))
		b = binary.AppendUvarint(b, uint64(m.LastIncludedIndex))
		b = binary.AppendUvarint(b, uint64(m.LastIncludedTerm))

	case *graft.InstallSnapshotResponse:
		b = binary.AppendUvarint(b, uint64(m.Term))
		b = binary.AppendUvarint(b, uint64(m.LastIncludedIndex))

	default:
		panic(fmt.Sprintf("driver: encode unknown message %T", m))
	}
	return b
}

// DecodeEnvelope decodes a payload produced by EncodeEnvelope.
func DecodeEnvelope(b []byte) (_ graft.Envelope, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("decode envelope: %v", r)
		}
	}()

	if len(b) > maxEnvelopeSize {
		return graft.Envelope{}, fmt.Errorf("envelope of %d bytes exceeds %d", len(b), maxEnvelopeSize)
	}
	b = verifyIntegrityChecksum(b)
	env := decodeEnvelope(&b)
	if len(b) != 0 {
		return graft.Envelope{}, errors.New("trailing bytes")
	}
	return env, nil
}

// decodeEnvelope decodes a header (see EncodeEnvelope) and advances b past it. It panics
// on invalid input.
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

// snapshotChunk carries Data at Offset of the snapshot at Msg's LastIncludedIndex.
type snapshotChunk struct {
	Msg    graft.Envelope // the core's *InstallSnapshot, untouched
	Offset uint64
	Data   []byte
	Done   bool
}

// EncodeSnapshotChunk encodes s for Transport.Send.
func EncodeSnapshotChunk(s snapshotChunk) []byte {
	// Wire format:
	//
	//   chunk = header (InstallSnapshot, see EncodeEnvelope)
	//         | offset:uvarint
	//         | len:uvarint
	//         | data:[len]
	//         | done:bool
	//         | crc32c:u32le
	//
	// CRC32C covers all preceding bytes.
	if _, ok := s.Msg.Message.(*graft.InstallSnapshot); !ok {
		panic(fmt.Sprintf("driver: snapshot chunk carries %T", s.Msg.Message))
	}
	b := appendEnvelope(nil, s.Msg)
	b = binary.AppendUvarint(b, s.Offset)
	b = binary.AppendUvarint(b, uint64(len(s.Data)))
	b = append(b, s.Data...)
	b = appendBool(b, s.Done)
	return appendIntegrityChecksum(b)
}

// DecodeSnapshotChunk decodes a payload produced by EncodeSnapshotChunk.
func DecodeSnapshotChunk(b []byte) (_ *snapshotChunk, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("decode snapshot chunk: %v", r)
		}
	}()

	if len(b) > maxEnvelopeSize {
		return nil, fmt.Errorf("snapshot chunk of %d bytes exceeds %d", len(b), maxEnvelopeSize)
	}
	b = verifyIntegrityChecksum(b)
	env := decodeEnvelope(&b)
	if _, ok := env.Message.(*graft.InstallSnapshot); !ok {
		return nil, fmt.Errorf("snapshot chunk carries %T", env.Message)
	}
	offset := uvarint(&b)
	data := blob(&b)
	done := boolean(&b)
	if len(b) != 0 {
		return nil, errors.New("trailing bytes")
	}
	return &snapshotChunk{
		Msg:    env,
		Offset: offset,
		Data:   data,
		Done:   done,
	}, nil
}

// snapshotAck tells the leader the follower holds every byte below Offset.
type snapshotAck struct {
	Index  graft.Index // snapshot being transferred
	Offset uint64      // next expected byte
}

// EncodeSnapshotAck encodes s for Transport.Send.
func EncodeSnapshotAck(s snapshotAck) []byte {
	// Wire format:
	//
	//   ack = index:uvarint
	//       | offset:uvarint
	//       | crc32c:u32le
	//
	// CRC32C covers all preceding bytes.
	b := binary.AppendUvarint(nil, uint64(s.Index))
	b = binary.AppendUvarint(b, s.Offset)
	return appendIntegrityChecksum(b)
}

// DecodeSnapshotAck decodes a payload produced by EncodeSnapshotAck.
func DecodeSnapshotAck(b []byte) (_ *snapshotAck, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("decode snapshot ack: %v", r)
		}
	}()
	b = verifyIntegrityChecksum(b)
	index := uvarint(&b)
	offset := uvarint(&b)
	if len(b) != 0 {
		return nil, errors.New("trailing bytes")
	}
	return &snapshotAck{
		Index:  graft.Index(index),
		Offset: offset,
	}, nil
}
