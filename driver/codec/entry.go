package codec

import (
	"encoding/binary"
	"fmt"

	"github.com/margynn/graft/core"
)

// appendEntries appends entries, count-prefixed.
func appendEntries(b []byte, entries []core.Entry) []byte {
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
func decodeEntries(b *[]byte) []core.Entry {
	n := uvarint(b)
	if n > uint64(len(*b))/3 { // prevent large allocations
		panic("invalid entry count")
	}
	entries := make([]core.Entry, 0, n)
	for range n {
		entries = append(entries, decodeEntry(b))
	}
	return entries
}

// appendEntry appends entry.
func appendEntry(b []byte, entry core.Entry) []byte {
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
	case core.EntryNoop:
		// no body
	case core.EntryConfig:
		// no body - yet
	case core.EntryPropose:
		b = appendBlob(b, e.Data)
	}
	return b
}

// decodeEntry decodes an entry (see appendEntry) and advances b past it. It panics on
// invalid input.
func decodeEntry(b *[]byte) core.Entry {
	index := uvarint(b)
	term := uvarint(b)

	var content core.EntryData
	switch typ := core.EntryType(u8(b)); typ {
	case core.EntryTypeNoop:
		content = core.EntryNoop{}
	case core.EntryTypeConfig:
		content = core.EntryConfig{} // not implemented yet
	case core.EntryTypePropose:
		content = core.EntryPropose{Data: blob(b)}
	default:
		panic(fmt.Sprintf("invalid entry type %d", typ))
	}

	return core.Entry{
		Index:   core.Index(index),
		Term:    core.Term(term),
		Content: content,
	}
}
