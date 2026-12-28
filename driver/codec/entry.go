package codec

import (
	"encoding/binary"
	"fmt"

	"github.com/margynn/graft/core"
)

// entryType identifies a log entry on the wire. Append only, never reorder or reuse.
type entryType uint8

const (
	entryInvalid entryType = iota
	entryTypeNoop
	entryTypePropose
	entryTypeConfig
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
	//     Config
	//       (see appendConfig)
	//
	b = binary.AppendUvarint(b, uint64(entry.Index))
	b = binary.AppendUvarint(b, uint64(entry.Term))

	switch e := entry.Content.(type) {
	case core.EntryNoop:
		b = append(b, byte(entryTypeNoop))
	case core.EntryConfig:
		b = append(b, byte(entryTypeConfig))
		b = appendConfig(b, e.Config)
	case core.EntryPropose:
		b = append(b, byte(entryTypePropose))
		b = appendBlob(b, e.Data)
	default:
		panic(fmt.Sprintf("codec: encode unknown entry %T", e))
	}
	return b
}

// decodeEntry decodes an entry (see appendEntry) and advances b past it. It panics on
// invalid input.
func decodeEntry(b *[]byte) core.Entry {
	index := uvarint(b)
	term := uvarint(b)

	var content core.EntryData
	switch typ := entryType(u8(b)); typ {
	case entryTypeNoop:
		content = core.EntryNoop{}
	case entryTypeConfig:
		content = core.EntryConfig{Config: decodeConfig(b)}
	case entryTypePropose:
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

func appendConfig(b []byte, c core.Config) []byte {
	// Wire format:
	//
	//   config = count_voters:uvarint
	//            count_learners:uvarint
	//            [voters:uvarint]
	//            [learners:uvarint]
	//
	countVoters := len(c.Voters)
	countLearners := len(c.Learners)
	b = binary.AppendUvarint(b, uint64(countVoters))
	b = binary.AppendUvarint(b, uint64(countLearners))
	for _, e := range c.Voters {
		b = binary.AppendUvarint(b, uint64(e))
	}
	for _, e := range c.Learners {
		b = binary.AppendUvarint(b, uint64(e))
	}
	return b
}

func decodeConfig(b *[]byte) core.Config {
	countVoters := uvarint(b)
	countLearners := uvarint(b)
	rem := uint64(len(*b))
	if countVoters > rem || countLearners > rem-countVoters {
		panic("invalid config count")
	}
	var c core.Config
	if countVoters > 0 {
		c.Voters = make([]core.NodeID, 0, countVoters)
		for range countVoters {
			c.Voters = append(c.Voters, core.NodeID(uvarint(b)))
		}
	}
	if countLearners > 0 {
		c.Learners = make([]core.NodeID, 0, countLearners)
		for range countLearners {
			c.Learners = append(c.Learners, core.NodeID(uvarint(b)))
		}
	}
	return c
}
