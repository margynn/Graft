package driver

import (
	"reflect"
	"testing"

	graft "github.com/margynn/graft/core"
)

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
