package codec

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/margynn/graft/core"
)

// EncodeSegment encodes p for Storage.Put.
func EncodeSegment(p *core.Persist) []byte {
	// Wire format:
	//
	//   segment = term:uvarint
	//           | votedFor:uvarint
	//           | snapshotIndex:uvarint
	//           | snapshotTerm:uvarint
	//           | entries (see appendEntries)
	//           | config (see appendConfig)
	//           | crc32c:u32le
	//
	// CRC32C covers all preceding bytes.

	b := binary.AppendUvarint(nil, uint64(p.Term))
	b = binary.AppendUvarint(b, uint64(p.VotedFor))
	b = binary.AppendUvarint(b, uint64(p.SnapshotIndex))
	b = binary.AppendUvarint(b, uint64(p.SnapshotTerm))
	b = appendEntries(b, p.Entries)
	b = appendConfig(b, p.Config)
	return appendIntegrityChecksum(b)
}

// DecodeSegment decodes a value produced by EncodeSegment.
func DecodeSegment(b []byte) (_ core.Persist, err error) {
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
	config := decodeConfig(&b)
	if len(b) != 0 {
		return core.Persist{}, errors.New("trailing bytes")
	}
	return core.Persist{
		Term:          core.Term(term),
		VotedFor:      core.NodeID(votedFor),
		SnapshotIndex: core.Index(snapshotIndex),
		SnapshotTerm:  core.Term(snapshotTerm),
		Config:        config,
		Entries:       entries,
	}, nil
}
