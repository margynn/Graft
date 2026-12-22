package codec

import (
	"encoding/binary"
	"errors"
	"fmt"

	graft "github.com/margynn/graft/core"
)

// EncodeSegment encodes p for Storage.Put.
func EncodeSegment(p graft.Persist) []byte {
	// Wire format:
	//
	//   segment = term:uvarint
	//           | votedFor:uvarint
	//           | snapshotIndex:uvarint
	//           | snapshotTerm:uvarint
	//           | entries (see appendEntries)
	//           | crc32c:u32le
	//
	// CRC32C covers all preceding bytes.

	b := binary.AppendUvarint(nil, uint64(p.Term))
	b = binary.AppendUvarint(b, uint64(p.VotedFor))
	b = binary.AppendUvarint(b, uint64(p.SnapshotIndex))
	b = binary.AppendUvarint(b, uint64(p.SnapshotTerm))
	b = appendEntries(b, p.Entries)
	return appendIntegrityChecksum(b)
}

// DecodeSegment decodes a value produced by EncodeSegment.
func DecodeSegment(b []byte) (_ graft.Persist, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("decode segment: %v", r)
		}
	}()
	b = verifyIntegrityChecksum(b)
	term := uvarint(&b)
	votedFor := uvarint(&b)
	snapshotIndex := uvarint(&b)
	snapshotTerm := uvarint(&b)
	entries := decodeEntries(&b)
	if len(b) != 0 {
		return graft.Persist{}, errors.New("trailing bytes")
	}
	return graft.Persist{
		Term:          graft.Term(term),
		VotedFor:      graft.NodeID(votedFor),
		SnapshotIndex: graft.Index(snapshotIndex),
		SnapshotTerm:  graft.Term(snapshotTerm),
		Entries:       entries,
	}, nil
}
