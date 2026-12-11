package driver

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/margynn/graft"
)

// journal maps Persist outputs onto Storage: one segment per Persist, replayed in order.
type journal struct {
	storage       Storage
	snapshotIndex graft.Index
	next          uint64 // key of the next segment
	first         uint64 // smallest key of a segment
}

func newJournal(s Storage) *journal {
	return &journal{
		storage:       s,
		snapshotIndex: 0,
		next:          0,
		first:         0,
	}
}

// open replays seg/0..seg/<last>, in order, into the state NewNode restores, and
// positions next after the last one. A missing segment means storage broke its contract.
func (j *journal) open(ctx context.Context) (graft.Persist, error) {
	next, first, err := j.count(ctx)
	if err != nil {
		return graft.Persist{}, err
	}
	segs := make([]graft.Persist, 0, next-first)
	for i := first; i < next; i++ {
		data, err := j.storage.Get(ctx, segKey(i))
		if err != nil {
			return graft.Persist{}, fmt.Errorf("storage get segment %d: %w", i, err)
		}
		if data == nil {
			return graft.Persist{}, fmt.Errorf("segment %d missing (last is %d)", i, next-1)
		}
		seg, err := DecodeSegment(data)
		if err != nil {
			return graft.Persist{}, fmt.Errorf("decode segment %d: %w", i, err)
		}
		segs = append(segs, seg)
	}
	persist, err := build(segs)
	if err != nil {
		return graft.Persist{}, err
	}
	j.first = first
	j.next = next
	j.snapshotIndex = persist.SnapshotIndex
	return persist, nil
}

// count returns the number of segments: the highest stored number + 1, 0 if none.
func (j *journal) count(ctx context.Context) (uint64, uint64, error) {
	keys, err := j.storage.List(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("storage list: %w", err)
	}
	var next, first uint64
	found := false
	for _, key := range keys {
		if !strings.HasPrefix(key, segPrefix) {
			continue // other driver keys (meta, …)
		}
		i, err := parseSegKey(key)
		if err != nil {
			return 0, 0, err
		}
		if !found || i < first {
			first = i
		}
		found = true
		next = max(next, i+1)
	}
	return next, first, nil
}

const (
	segPrefix  = "seg_"
	snapPrefix = "snap_"
	metaKey    = "meta"
)

func segKey(n uint64) string { return fmt.Sprintf(segPrefix+"%016x", n) }

func parseSegKey(key string) (uint64, error) {
	n, err := strconv.ParseUint(strings.TrimPrefix(key, segPrefix), 16, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid segment key %q: %w", key, err)
	}
	return n, nil
}

// write durably appends p as seg/<next>.
func (j *journal) write(ctx context.Context, p graft.Persist) error {
	key := segKey(j.next)
	if err := j.storage.Put(ctx, key, EncodeSegment(p)); err != nil {
		return fmt.Errorf("journal write %v: %w", key, err)
	}
	j.next++ // only once durable: no gap on a failed Put

	if p.SnapshotIndex > j.snapshotIndex { // base segment: earlier ones are obsolete
		for i := j.first; i < j.next-1; i++ { // ascending: a crash leaves a contiguous suffix
			if err := j.storage.Delete(ctx, segKey(i)); err != nil {
				break // retry suppression next time
			}
			j.first = i + 1
		}
		j.snapshotIndex = p.SnapshotIndex
	}
	return nil
}

// build folds segments, in order, into the state NewNode restores: the last term and
// vote win; each segment's entries replace the log from their first index on.
func build(segs []graft.Persist) (graft.Persist, error) {
	var state graft.Persist
	for i, p := range segs {
		state.Term = p.Term
		state.VotedFor = p.VotedFor
		if p.SnapshotIndex > state.SnapshotIndex { // base: resets the log
			state.SnapshotIndex = p.SnapshotIndex
			state.SnapshotTerm = p.SnapshotTerm
			state.Entries = nil
		}
		if len(p.Entries) == 0 {
			continue
		}
		from, first := p.Entries[0].Index, state.SnapshotIndex+1
		if from < first || from > first+graft.Index(len(state.Entries)) {
			return graft.Persist{}, fmt.Errorf(
				"segment %d: entries from %d, log is [%d, %d)",
				i, from, first, first+graft.Index(len(state.Entries)),
			)
		}
		state.Entries = append(state.Entries[:from-first], p.Entries...)
	}
	return state, nil
}

const segmentV1 = 1

func EncodeSegment(p graft.Persist) []byte {
	// Wire format:
	//
	//   segment = version:u8
	//          | term:uvarint
	//          | votedFor:uvarint
	//			| snapshotIndex:uvarint
	//			| snapshotTerm:uvarint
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
	b = binary.AppendUvarint(b, uint64(p.SnapshotIndex))
	b = binary.AppendUvarint(b, uint64(p.SnapshotTerm))
	b = append(b, encodeEntries(p.Entries)...)
	return appendIntegrityChecksum(b)
}

func DecodeSegment(b []byte) (_ graft.Persist, err error) {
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
