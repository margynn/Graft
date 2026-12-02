package driver

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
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
	return &journal{storage: s, next: 0}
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

	b := []byte{}
	b = binary.AppendUvarint(b, segmentV1)
	b = binary.AppendUvarint(b, uint64(p.Term))
	b = binary.AppendUvarint(b, uint64(p.VotedFor))
	b = append(b, encodeEntries(p.Entries)...)
	return appendIntegrityChecksum(b)
}

func decodeSegment(b []byte) (_ graft.Persist, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("decode segment: %v", r)
		}
	}()

	b, ok := verifyIntegrityChecksum(b)
	if !ok {
		return graft.Persist{}, errors.New("failed checksum")
	}

	version := uvarint(&b)
	if version != segmentV1 {
		return graft.Persist{}, errors.New("version mismatch")
	}

	term := uvarint(&b)
	votedFor := uvarint(&b)
	entries := decodeEntries(&b)

	if len(b) != 0 {
		return graft.Persist{}, errors.New("trailing bytes")
	}

	return graft.Persist{
		Term:     graft.Term(term),
		VotedFor: graft.NodeID(votedFor),
		Entries:  entries,
	}, nil
}
