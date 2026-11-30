package graft

import (
	"reflect"
	"slices"
	"testing"
)

func TestRaftLogTermAt(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		entries   []Entry
		index     Index
		want      Term
		wantPanic bool
	}{
		"empty base": {},
		"base": {
			entries: []Entry{{Index: 1, Term: 2}},
		},
		"first": {
			entries: []Entry{{Index: 1, Term: 2}, {Index: 2, Term: 3}},
			index:   1,
			want:    2,
		},
		"last": {
			entries: []Entry{{Index: 1, Term: 2}, {Index: 2, Term: 3}},
			index:   2,
			want:    3,
		},
		"missing": {
			index:     1,
			wantPanic: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			defer func() {
				if got := recover() != nil; got != tt.wantPanic {
					t.Errorf("panic = %v, want %v", got, tt.wantPanic)
				}
			}()
			l := raftLog{entries: tt.entries}
			if got := l.termAt(tt.index); got != tt.want {
				t.Errorf("termAt(%d) = %d, want %d", tt.index, got, tt.want)
			}
		})
	}
}

func TestRaftLogFromIndex(t *testing.T) {
	t.Parallel()

	a := Entry{Index: 1, Term: 1}
	b := Entry{Index: 2, Term: 2}
	c := Entry{Index: 3, Term: 2}
	tests := map[string]struct {
		entries   []Entry
		index     Index
		want      []Entry
		wantPanic bool
	}{
		"empty": {
			index: 1,
		},
		"first": {
			entries: []Entry{a, b, c},
			index:   1,
			want:    []Entry{a, b, c},
		},
		"middle": {
			entries: []Entry{a, b, c},
			index:   2,
			want:    []Entry{b, c},
		},
		"last": {
			entries: []Entry{a, b, c},
			index:   3,
			want:    []Entry{c},
		},
		"after last": {
			entries: []Entry{a, b, c},
			index:   4,
		},
		"zero": {
			wantPanic: true,
		},
		"beyond end": {
			entries:   []Entry{a},
			index:     3,
			wantPanic: true,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			defer func() {
				if got := recover() != nil; got != tt.wantPanic {
					t.Errorf("panic = %v, want %v", got, tt.wantPanic)
				}
			}()
			l := raftLog{entries: tt.entries}
			got := l.fromIndex(tt.index)
			if len(got) == 0 && len(tt.want) == 0 {
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("fromIndex(%d) = %v, want %v", tt.index, got, tt.want)
			}
		})
	}
}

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
		wantFrom               Index
	}{
		{"empty", nil, nil, nil, 0},
		{"first append", nil, []Entry{a, b}, []Entry{a, b}, 1},
		{"extend", []Entry{a}, []Entry{b, d}, []Entry{a, b, d}, 2},
		{"repeat", []Entry{a, c, d}, []Entry{a, c, d}, []Entry{a, c, d}, 0},
		{"preserve suffix", []Entry{a, c, d}, []Entry{a, c}, []Entry{a, c, d}, 0},
		{"replace suffix", []Entry{a, b, {Index: 3, Term: 1}}, []Entry{a, c, d}, []Entry{a, c, d}, 2},
		{"truncate suffix", []Entry{a, b, d}, []Entry{c}, []Entry{a, c}, 2},
		{"replace first", []Entry{a, b}, []Entry{{Index: 1, Term: 2}}, []Entry{{Index: 1, Term: 2}}, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			l := raftLog{entries: slices.Clone(tt.initial)}
			if from := l.appendEntries(tt.entries); from != tt.wantFrom {
				t.Fatalf("appendEntries = %d, want %d", from, tt.wantFrom)
			}
			if !reflect.DeepEqual(l.entries, tt.want) {
				t.Fatalf("entries = %+v, want %+v", l.entries, tt.want)
			}
		})
	}
}
