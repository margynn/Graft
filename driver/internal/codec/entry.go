package codec

import (
	"encoding/binary"
	"fmt"

	graft "github.com/margynn/graft/core"
)

// appendEntries appends entries, count-prefixed.
func appendEntries(b []byte, entries []graft.Entry) []byte {
	// Wire format:
	//
	//   entries = count:uvarint
	//           | entry[count] (see appendEntry)
	b = binary.AppendUvarint(b, uint64(len(entries)))
	for _, e := range entries {
		b = appendEntry(b, e)
	}
	return b
}

// decodeEntries decodes entries (see appendEntries) and advances b past them. It panics
// on invalid input.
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

// appendEntry appends entry.
func appendEntry(b []byte, entry graft.Entry) []byte {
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
	b = binary.AppendUvarint(b, uint64(entry.Index))
	b = binary.AppendUvarint(b, uint64(entry.Term))
	b = append(b, byte(entry.Content.Type()))

	switch e := entry.Content.(type) {
	case graft.EntryNoop, graft.EntryMembership: // no body
	case graft.EntryPropose:
		b = appendBlob(b, e.Data)
	}
	return b
}

// decodeEntry decodes an entry (see appendEntry) and advances b past it. It panics on
// invalid input.
func decodeEntry(b *[]byte) graft.Entry {
	index := uvarint(b)
	term := uvarint(b)

	var content graft.EntryData
	switch typ := graft.EntryType(u8(b)); typ {
	case graft.EntryTypeNoop:
		content = graft.EntryNoop{}
	case graft.EntryTypeMembership:
		content = graft.EntryMembership{} // not implemented yet
	case graft.EntryTypePropose:
		content = graft.EntryPropose{Data: blob(b)}
	default:
		panic(fmt.Sprintf("invalid entry type %d", typ))
	}

	return graft.Entry{
		Index:   graft.Index(index),
		Term:    graft.Term(term),
		Content: content,
	}
}
