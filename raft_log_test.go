package graft

import (
	"reflect"
	"slices"
	"testing"
)

func TestRaftLogPosition(t *testing.T) {
	t.Parallel()
	var l raftLog
	if l.lastIndex() != 0 || l.lastTerm() != 0 {
		t.Fatal("empty log must end at (0, 0)")
	}
	l.appendEntries([]Entry{{Index: 1, Term: 2}, {Index: 2, Term: 3}})
	if l.lastIndex() != 2 || l.lastTerm() != 3 {
		t.Fatalf("last position = (%d, %d), want (2, 3)", l.lastIndex(), l.lastTerm())
	}
}

func TestRaftLogMatches(t *testing.T) {
	t.Parallel()
	for _, entries := range [][]Entry{nil, {{Index: 1, Term: 2}, {Index: 2, Term: 3}}} {
		l := raftLog{entries: entries}
		for _, tt := range []struct {
			index Index
			term  Term
			want  bool
		}{
			{0, 0, true},
			{0, 1, false},
			{1, 2, len(entries) > 0},
			{2, 3, len(entries) > 0},
			{1, 3, false},
			{3, 3, false},
			{^Index(0), 0, false},
		} {
			if got := l.matches(tt.index, tt.term); got != tt.want {
				t.Errorf(
					"log %v: matches(%d, %d) = %v, want %v",
					entries, tt.index, tt.term, got, tt.want,
				)
			}
		}
	}
}

func TestRaftLogAppendEntries(t *testing.T) {
	t.Parallel()
	a := Entry{Index: 1, Term: 1}
	b := Entry{Index: 2, Term: 1}
	c := Entry{Index: 2, Term: 2}
	d := Entry{Index: 3, Term: 2}
	for _, tt := range []struct {
		name                   string
		initial, entries, want []Entry
	}{
		{"empty", nil, nil, nil},
		{"first append", nil, []Entry{a, b}, []Entry{a, b}},
		{"extend", []Entry{a}, []Entry{b, d}, []Entry{a, b, d}},
		{"repeat", []Entry{a, c, d}, []Entry{a, c, d}, []Entry{a, c, d}},
		{"preserve suffix", []Entry{a, c, d}, []Entry{a, c}, []Entry{a, c, d}},
		{"replace suffix", []Entry{a, b, {Index: 3, Term: 1}}, []Entry{a, c, d}, []Entry{a, c, d}},
		{"truncate suffix", []Entry{a, b, d}, []Entry{c}, []Entry{a, c}},
		{"replace first", []Entry{a, b}, []Entry{{Index: 1, Term: 2}}, []Entry{{Index: 1, Term: 2}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			l := raftLog{entries: slices.Clone(tt.initial)}
			l.appendEntries(tt.entries)
			if !reflect.DeepEqual(l.entries, tt.want) {
				t.Fatalf("entries = %+v, want %+v", l.entries, tt.want)
			}
		})
	}
}
