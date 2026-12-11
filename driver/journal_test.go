package driver

import (
	"bytes"
	"encoding/binary"
	"reflect"
	"testing"

	"github.com/margynn/graft"
)

func TestSegmentRoundTrip(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		p graft.Persist
	}{
		"zero":       {p: graft.Persist{}},
		"state only": {p: graft.Persist{Term: 3, VotedFor: 2}},
		"snapshot": {
			p: graft.Persist{
				Term:          4,
				SnapshotIndex: 10,
				SnapshotTerm:  3,
				Entries:       []graft.Entry{{Index: 11, Term: 4, Content: graft.EntryNoop{}}},
			},
		},
		"entries": {
			p: graft.Persist{
				Term:     2,
				VotedFor: 1,
				Entries: []graft.Entry{
					{Index: 1, Term: 1, Content: graft.EntryPropose{Data: []byte("a")}},
					{Index: 2, Term: 2, Content: graft.EntryPropose{Data: []byte("bc")}},
				},
			},
		},
		"no-op entry": {
			p: graft.Persist{
				Term:    2,
				Entries: []graft.Entry{{Index: 5, Term: 2, Content: graft.EntryNoop{}}},
			},
		},
		"large values": {
			p: graft.Persist{
				Term:     1 << 62,
				VotedFor: 1 << 40,
				Entries: []graft.Entry{
					{
						Index:   1 << 50,
						Term:    1 << 62,
						Content: graft.EntryPropose{Data: bytes.Repeat([]byte{0xff}, 1<<16)},
					},
				},
			},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got, err := DecodeSegment(EncodeSegment(tt.p))
			if err != nil {
				t.Fatal(err)
			}
			if !equalPersist(got, tt.p) {
				t.Fatalf("got %+v, want %+v", got, tt.p)
			}
		})
	}
}

func TestDecodeSegmentInvalid(t *testing.T) {
	t.Parallel()

	valid := EncodeSegment(graft.Persist{
		Term:    1,
		Entries: []graft.Entry{{Index: 1, Term: 1, Content: graft.EntryPropose{Data: []byte("x")}}},
	})
	flipped := bytes.Clone(valid)
	flipped[1] ^= 0xff

	tests := map[string]struct {
		b []byte
	}{
		"nil":                   {b: nil},
		"shorter than checksum": {b: []byte{1, 2, 3}},
		"checksum only":         {b: appendIntegrityChecksum(nil)},
		"truncated":             {b: valid[:len(valid)-1]},
		"corrupted byte":        {b: flipped},
		"truncated varint":      {b: appendIntegrityChecksum([]byte{0x80})},
		"missing fields":        {b: appendIntegrityChecksum([]byte{1})},
		"count beyond buffer":   {b: appendIntegrityChecksum(uvarints(0, 0, 0, 0, 1<<40))},
		"data beyond buffer": {
			// term, vote, snapshot, count, then index, term, type=Propose, len 100
			b: appendIntegrityChecksum(uvarints(0, 0, 0, 0, 1, 1, 1, uint64(graft.EntryTypePropose), 100)),
		},
		"trailing bytes": {
			b: appendIntegrityChecksum(append(uvarints(0, 0, 0, 0, 0), 0)),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if p, err := DecodeSegment(tt.b); err == nil {
				t.Fatalf("decoded %+v, want an error", p)
			}
		})
	}
}

func TestBuild(t *testing.T) {
	t.Parallel()

	e := func(index graft.Index, term graft.Term) graft.Entry {
		return graft.Entry{Index: index, Term: term, Content: graft.EntryNoop{}}
	}
	tests := map[string]struct {
		segs    []graft.Persist
		want    graft.Persist
		wantErr bool
	}{
		"no segment": {},
		"state only": {
			segs: []graft.Persist{{Term: 1, VotedFor: 2}},
			want: graft.Persist{Term: 1, VotedFor: 2},
		},
		"last state wins": {
			segs: []graft.Persist{{Term: 1, VotedFor: 2}, {Term: 3}},
			want: graft.Persist{Term: 3},
		},
		"append": {
			segs: []graft.Persist{
				{Term: 1, Entries: []graft.Entry{e(1, 1), e(2, 1)}},
				{Term: 1, Entries: []graft.Entry{e(3, 1)}},
			},
			want: graft.Persist{Term: 1, Entries: []graft.Entry{e(1, 1), e(2, 1), e(3, 1)}},
		},
		"state-only segment keeps the log": {
			segs: []graft.Persist{
				{Term: 1, Entries: []graft.Entry{e(1, 1)}},
				{Term: 2, VotedFor: 3},
			},
			want: graft.Persist{Term: 2, VotedFor: 3, Entries: []graft.Entry{e(1, 1)}},
		},
		"truncate and append": {
			segs: []graft.Persist{
				{Term: 1, Entries: []graft.Entry{e(1, 1), e(2, 1), e(3, 1)}},
				{Term: 2, Entries: []graft.Entry{e(2, 2)}},
			},
			want: graft.Persist{Term: 2, Entries: []graft.Entry{e(1, 1), e(2, 2)}},
		},
		"rewrite from 1": {
			segs: []graft.Persist{
				{Term: 1, Entries: []graft.Entry{e(1, 1), e(2, 1)}},
				{Term: 2, Entries: []graft.Entry{e(1, 2)}},
			},
			want: graft.Persist{Term: 2, Entries: []graft.Entry{e(1, 2)}},
		},
		"entries from 0": {
			segs:    []graft.Persist{{Term: 1, Entries: []graft.Entry{e(0, 1)}}},
			wantErr: true,
		},
		"gap on empty log": {
			segs:    []graft.Persist{{Term: 1, Entries: []graft.Entry{e(2, 1)}}},
			wantErr: true,
		},
		"gap after log": {
			segs: []graft.Persist{
				{Term: 1, Entries: []graft.Entry{e(1, 1)}},
				{Term: 1, Entries: []graft.Entry{e(3, 1)}},
			},
			wantErr: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got, err := build(tt.segs)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("built %+v, want an error", got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !equalPersist(got, tt.want) {
				t.Fatalf("got %+v, want %+v", got, tt.want)
			}
		})
	}
}

// build must not write into the segments it reads: a later truncation reuses the
// rebuilt log, never a segment's backing array.
func TestBuildDoesNotAliasSegments(t *testing.T) {
	t.Parallel()

	first := []graft.Entry{
		{Index: 1, Term: 1, Content: graft.EntryNoop{}},
		{Index: 2, Term: 1, Content: graft.EntryNoop{}},
	}
	segs := []graft.Persist{
		{Term: 2, Entries: first},
		{Term: 2, Entries: []graft.Entry{{Index: 2, Term: 2, Content: graft.EntryNoop{}}}},
	}
	if _, err := build(segs); err != nil {
		t.Fatal(err)
	}
	if first[1].Term != 1 {
		t.Fatalf("segment 0 modified: %+v", first)
	}
}

// uvarints encodes vs as uvarints, without checksum.
func uvarints(vs ...uint64) []byte {
	var b []byte
	for _, v := range vs {
		b = binary.AppendUvarint(b, v)
	}
	return b
}

// equalPersist compares a and b, treating nil and empty slices as equal.
func equalPersist(a, b graft.Persist) bool {
	if a.Term != b.Term || a.VotedFor != b.VotedFor ||
		a.SnapshotIndex != b.SnapshotIndex || a.SnapshotTerm != b.SnapshotTerm ||
		len(a.Entries) != len(b.Entries) {
		return false
	}
	for i := range a.Entries {
		x, y := a.Entries[i], b.Entries[i]
		if x.Index != y.Index || x.Term != y.Term || !reflect.DeepEqual(x.Content, y.Content) {
			return false
		}
	}
	return true
}
