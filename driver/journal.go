package driver

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"slices"
	"strconv"
	"strings"

	"github.com/margynn/graft"
)

// journal maps Persist outputs onto Storage: one segment per Persist, replayed in order.
type journal struct {
	storage Storage
	next    uint64 // key of the next segment
}

func newJournal(s Storage) *journal {
	return &journal{storage: s}
}

// open replays every segment, in order, into the state NewNode restores, and positions
// next after the last one.
func (j *journal) open(ctx context.Context) (graft.Persist, error) {
	ns, err := j.segments(ctx)
	if err != nil {
		return graft.Persist{}, err
	}
	segs := make([]graft.Persist, 0, len(ns))
	for _, n := range ns {
		data, err := j.storage.Get(ctx, segKey(n))
		if err != nil {
			return graft.Persist{}, fmt.Errorf("storage get segment %d: %w", n, err)
		}
		if data == nil {
			return graft.Persist{}, fmt.Errorf("segment %d listed but absent", n)
		}
		seg, err := decodeSegment(data)
		if err != nil {
			return graft.Persist{}, fmt.Errorf("decode segment %d: %w", n, err)
		}
		segs = append(segs, seg)
	}
	j.next = uint64(len(ns))
	return build(segs)
}

// segments returns the stored segment numbers, sorted. They must be 0, 1, 2, ...: a gap
// means storage broke its contract.
func (j *journal) segments(ctx context.Context) ([]uint64, error) {
	keys, err := j.storage.List(ctx, segPrefix) // any order
	if err != nil {
		return nil, fmt.Errorf("storage list: %w", err)
	}
	ns := make([]uint64, 0, len(keys))
	for _, key := range keys {
		n, err := parseSegKey(key)
		if err != nil {
			return nil, err
		}
		ns = append(ns, n)
	}
	slices.Sort(ns)
	for i, n := range ns {
		if n != uint64(i) {
			return nil, fmt.Errorf("segment %d missing (found %d)", i, n)
		}
	}
	return ns, nil
}

const segPrefix = "seg/"

func segKey(n uint64) string { return fmt.Sprintf(segPrefix+"%016x", n) }

func parseSegKey(key string) (uint64, error) {
	hex, ok := strings.CutPrefix(key, segPrefix)
	if !ok || len(hex) != 16 {
		return 0, fmt.Errorf("invalid segment key %q", key)
	}
	n, err := strconv.ParseUint(hex, 16, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid segment key %q: %w", key, err)
	}
	return n, nil
}

// write durably appends p as seg/<next>.
func (j *journal) write(ctx context.Context, p graft.Persist) error {
	key := segKey(j.next)
	if err := j.storage.Put(ctx, key, encodeSegment(p)); err != nil {
		return fmt.Errorf("journal write %v: %w", key, err)
	}
	j.next++ // only once durable: no gap on a failed Put
	return nil
}

// build folds segments, in order, into the state NewNode restores: the last term and
// vote win; each segment's entries replace the log from their first index on.
func build(segs []graft.Persist) (graft.Persist, error) {
	var state graft.Persist
	for i, p := range segs {
		state.Term, state.VotedFor = p.Term, p.VotedFor
		if len(p.Entries) == 0 {
			continue
		}
		from := p.Entries[0].Index
		if from == 0 || from > graft.Index(len(state.Entries))+1 {
			return graft.Persist{}, fmt.Errorf(
				"segment %d: entries from %d, log ends at %d",
				i,
				from,
				len(state.Entries),
			)
		}
		state.Entries = append(state.Entries[:from-1], p.Entries...)
	}
	return state, nil
}

const segmentV1 = 1

func encodeSegment(p graft.Persist) []byte {
	// Wire format:
	//
	//   segment = version:u8
	//          | term:uvarint
	//          | votedFor:uvarint
	//          | count:uvarint
	//          | entry[count]
	//          | crc32c:u32le
	//
	//   entry   = index:uvarint
	//           | term:uvarint
	//           | len:uvarint
	//           | data:[len]
	//
	// CRC32C covers all preceding bytes.

	b := []byte{segmentV1}
	b = binary.AppendUvarint(b, uint64(p.Term))
	b = binary.AppendUvarint(b, uint64(p.VotedFor))
	b = binary.AppendUvarint(b, uint64(len(p.Entries)))
	for _, e := range p.Entries {
		b = binary.AppendUvarint(b, uint64(e.Index))
		b = binary.AppendUvarint(b, uint64(e.Term))
		b = binary.AppendUvarint(b, uint64(len(e.Data)))
		b = append(b, e.Data...)
	}
	return appendChecksum(b)
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func appendChecksum(buf []byte) []byte {
	checksum := crc32.Checksum(buf, castagnoli)
	return binary.LittleEndian.AppendUint32(buf, checksum)
}

func verifyChecksum(buf []byte) bool {
	if len(buf) < 4 { // 32bits
		return false
	}
	payload := buf[:len(buf)-4]
	expected := binary.LittleEndian.Uint32(buf[len(buf)-4:])
	actual := crc32.Checksum(payload, castagnoli)
	return actual == expected
}

func decodeSegment(b []byte) (_ graft.Persist, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("decode segment: %v", r)
		}
	}()

	if !verifyChecksum(b) {
		return graft.Persist{}, errors.New("failed checksum")
	}

	b = b[:len(b)-4]

	version := b[0]
	b = b[1:]
	if version != segmentV1 {
		return graft.Persist{}, errors.New("version mismatch")
	}

	term := uvarint(&b)
	votedFor := uvarint(&b)
	n := uvarint(&b)

	// One entry is at least 3 octets - prevent huge allocations
	// on malformed count
	if n > uint64(len(b))/3 {
		return graft.Persist{}, errors.New("invalid entry count")
	}

	entries := make([]graft.Entry, n)
	for k := range entries {
		index := uvarint(&b)
		entryTerm := uvarint(&b)
		dn := uvarint(&b)

		if dn > uint64(len(b)) {
			return graft.Persist{}, errors.New("invalid entry data length")
		}

		data := b[:dn]
		b = b[dn:]

		entries[k] = graft.Entry{
			Index: graft.Index(index),
			Term:  graft.Term(entryTerm),
			Data:  data,
		}
	}

	if len(b) != 0 {
		return graft.Persist{}, errors.New("trailing bytes")
	}

	return graft.Persist{
		Term:     graft.Term(term),
		VotedFor: graft.NodeID(votedFor),
		Entries:  entries,
	}, nil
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
