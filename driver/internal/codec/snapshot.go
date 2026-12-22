package codec

import (
	"encoding/binary"

	graft "github.com/margynn/graft/core"
)

// Chunk carries Data at Offset of Snapshot.
type Chunk struct {
	Snapshot graft.InstallSnapshot
	Offset   uint64
	Data     []byte
	Done     bool
}

// appendChunk appends c, without checksum.
func appendChunk(b []byte, c *Chunk) []byte {
	// Wire format:
	//
	//   chunk = term:uvarint | leaderID:uvarint
	//         | lastIncludedIndex:uvarint
	// 		   | lastIncludedTerm:uvarint
	//         | offset:uvarint
	//         | len:uvarint
	//         | data:[len]
	//         | done:bool
	b = binary.AppendUvarint(b, uint64(c.Snapshot.Term))
	b = binary.AppendUvarint(b, uint64(c.Snapshot.LeaderID))
	b = binary.AppendUvarint(b, uint64(c.Snapshot.LastIncludedIndex))
	b = binary.AppendUvarint(b, uint64(c.Snapshot.LastIncludedTerm))
	b = binary.AppendUvarint(b, c.Offset)
	b = appendBlob(b, c.Data)
	return appendBool(b, c.Done)
}

// decodeChunk decodes a chunk (see appendChunk) and advances b past it. It panics on
// invalid input.
func decodeChunk(b *[]byte) *Chunk {
	snapshot := graft.InstallSnapshot{
		Term:              graft.Term(uvarint(b)),
		LeaderID:          graft.NodeID(uvarint(b)),
		LastIncludedIndex: graft.Index(uvarint(b)),
		LastIncludedTerm:  graft.Term(uvarint(b)),
	}
	offset := uvarint(b)
	data := blob(b)
	done := boolean(b)
	return &Chunk{Snapshot: snapshot, Offset: offset, Data: data, Done: done}
}

// Ack tells the leader the follower holds every byte below Offset of the
// snapshot at Index, sent in Term.
type Ack struct {
	Term   graft.Term  // leader's term: tells two transfers at the same Index apart
	Index  graft.Index // snapshot being transferred
	Offset uint64      // next expected byte
}

// appendAck appends a, without checksum.
func appendAck(b []byte, a *Ack) []byte {
	// Wire format:
	//
	//   ack = term:uvarint
	//       | index:uvarint
	//       | offset:uvarint
	b = binary.AppendUvarint(b, uint64(a.Term))
	b = binary.AppendUvarint(b, uint64(a.Index))
	return binary.AppendUvarint(b, a.Offset)
}

// decodeAck decodes an ack (see appendAck) and advances b past it. It panics on invalid
// input.
func decodeAck(b *[]byte) *Ack {
	term := uvarint(b)
	index := uvarint(b)
	offset := uvarint(b)
	return &Ack{Term: graft.Term(term), Index: graft.Index(index), Offset: offset}
}
