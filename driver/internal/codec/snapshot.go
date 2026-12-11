package codec

import (
	"encoding/binary"
	"fmt"

	"github.com/margynn/graft"
)

// Chunk carries Data at Offset of the snapshot at Msg's LastIncludedIndex.
type Chunk struct {
	Msg    graft.Envelope // the core's *InstallSnapshot, untouched
	Offset uint64
	Data   []byte
	Done   bool
}

// appendChunk appends c, without checksum.
func appendChunk(b []byte, c *Chunk) []byte {
	// Wire format:
	//
	//   chunk = envelope (InstallSnapshot, see appendEnvelope)
	//         | offset:uvarint
	//         | len:uvarint
	//         | data:[len]
	//         | done:bool
	if _, ok := c.Msg.Message.(*graft.InstallSnapshot); !ok {
		panic(fmt.Sprintf("codec: snapshot chunk carries %T", c.Msg.Message))
	}
	b = appendEnvelope(b, c.Msg)
	b = binary.AppendUvarint(b, c.Offset)
	b = appendBlob(b, c.Data)
	return appendBool(b, c.Done)
}

// decodeChunk decodes a chunk (see appendChunk) and advances b past it. It panics on
// invalid input.
func decodeChunk(b *[]byte) *Chunk {
	env := decodeEnvelope(b)
	if _, ok := env.Message.(*graft.InstallSnapshot); !ok {
		panic(fmt.Sprintf("snapshot chunk carries %T", env.Message))
	}
	offset := uvarint(b)
	data := blob(b)
	done := boolean(b)
	return &Chunk{Msg: env, Offset: offset, Data: data, Done: done}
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
