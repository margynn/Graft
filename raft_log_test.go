package graft

import (
	"bytes"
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
			entries: []Entry{{Index: 1, Term: 2, Content: EntryNoop{}}},
		},
		"first": {
			entries: []Entry{
				{Index: 1, Term: 2, Content: EntryNoop{}},
				{Index: 2, Term: 3, Content: EntryNoop{}},
			},
			index: 1,
			want:  2,
		},
		"last": {
			entries: []Entry{
				{Index: 1, Term: 2, Content: EntryNoop{}},
				{Index: 2, Term: 3, Content: EntryNoop{}},
			},
			index: 2,
			want:  3,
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

	a := Entry{Index: 1, Term: 1, Content: EntryNoop{}}
	b := Entry{Index: 2, Term: 2, Content: EntryNoop{}}
	c := Entry{Index: 3, Term: 2, Content: EntryNoop{}}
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
	l.appendEntries(
		[]Entry{
			{Index: 1, Term: 2, Content: EntryNoop{}},
			{Index: 2, Term: 3, Content: EntryNoop{}},
		},
	)
	if l.lastIndex() != 2 || l.lastTerm() != 3 {
		t.Fatalf("last position = (%d, %d), want (2, 3)", l.lastIndex(), l.lastTerm())
	}
}

func TestRaftLogMatches(t *testing.T) {
	t.Parallel()
	for _, entries := range [][]Entry{nil, {
		{Index: 1, Term: 2, Content: EntryNoop{}},
		{Index: 2, Term: 3, Content: EntryNoop{}},
	}} {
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
	a := Entry{Index: 1, Term: 1, Content: EntryNoop{}}
	b := Entry{Index: 2, Term: 1, Content: EntryNoop{}}
	c := Entry{Index: 2, Term: 2, Content: EntryNoop{}}
	d := Entry{Index: 3, Term: 2, Content: EntryNoop{}}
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
		{"replace suffix", []Entry{a, b, {Index: 3, Term: 1, Content: EntryNoop{}}}, []Entry{a, c, d}, []Entry{a, c, d}, 2},
		{"truncate suffix", []Entry{a, b, d}, []Entry{c}, []Entry{a, c}, 2},
		{
			"replace first",
			[]Entry{a, b},
			[]Entry{{Index: 1, Term: 2, Content: EntryNoop{}}},
			[]Entry{{Index: 1, Term: 2, Content: EntryNoop{}}},
			1,
		},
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

// log112223 is a follower or leader log with terms [1, 1, 2, 2, 2, 3] at indices 1..6.
func log112223() raftLog {
	terms := []Term{1, 1, 2, 2, 2, 3}
	entries := make([]Entry, len(terms))
	for i, term := range terms {
		entries[i] = Entry{Index: Index(i + 1), Term: term, Content: EntryNoop{}}
	}
	return raftLog{entries: entries}
}

func TestRaftLogConflictHint(t *testing.T) {
	t.Parallel()
	l := log112223()
	for _, tt := range []struct {
		name      string
		index     Index
		wantIndex Index
		wantTerm  Term
	}{
		// Too short: no term to report, retry right after our last entry.
		{"beyond last", 10, 7, 0},
		{"just after last", 7, 7, 0},
		// Conflict: report our term at index and where that term starts in our log.
		{"middle of term", 4, 3, 2},
		{"start of term", 3, 3, 2},
		{"first term", 2, 1, 1},
		{"last entry", 6, 6, 3},
	} {
		index, term := l.conflictHint(tt.index)
		if index != tt.wantIndex || term != tt.wantTerm {
			t.Errorf("%s: conflictHint(%d) = (%d, %d), want (%d, %d)",
				tt.name, tt.index, index, term, tt.wantIndex, tt.wantTerm)
		}
	}

	var empty raftLog
	if index, term := empty.conflictHint(3); index != 1 || term != 0 {
		t.Errorf("empty log: conflictHint(3) = (%d, %d), want (1, 0)", index, term)
	}
}

func TestRaftLogLastIndexOf(t *testing.T) {
	t.Parallel()
	l := log112223()
	for term, want := range map[Term]Index{1: 2, 2: 5, 3: 6, 4: 0} {
		if got := l.lastIndexOf(term); got != want {
			t.Errorf("lastIndexOf(%d) = %d, want %d", term, got, want)
		}
	}
	var empty raftLog
	if got := empty.lastIndexOf(1); got != 0 {
		t.Errorf("empty log: lastIndexOf(1) = %d, want 0", got)
	}
}

func TestRaftLogRetryIndex(t *testing.T) {
	t.Parallel()
	l := log112223() // leader log
	for _, tt := range []struct {
		name          string
		conflictIndex Index
		conflictTerm  Term
		want          Index
	}{
		// Follower log too short: take its hint as is.
		{"short follower log", 4, 0, 4},
		// Leader holds the term: logs agree up to the leader's last entry of that term.
		{"leader holds term", 3, 2, 6},
		{"leader holds first term", 1, 1, 3},
		// Leader never had the term: skip the follower's whole term.
		{"leader lacks term", 4, 4, 4},
	} {
		if got := l.retryIndex(tt.conflictIndex, tt.conflictTerm); got != tt.want {
			t.Errorf("%s: retryIndex(%d, %d) = %d, want %d",
				tt.name, tt.conflictIndex, tt.conflictTerm, got, tt.want)
		}
	}
}

func TestRaftLogEntriesFrom(t *testing.T) {
	t.Parallel()
	entries := []Entry{
		{Content: EntryPropose{Data: []byte("aa")}},
		{Content: EntryPropose{Data: []byte("bbb")}},
		{Content: EntryPropose{Data: []byte("cccc")}},
	}
	cases := map[string]struct {
		index    Index
		maxBytes uint64
		want     []Entry
	}{
		"all entries fit": {
			index:    1,
			maxBytes: 9,
			want:     entries,
		},
		"exact boundary": {
			index:    1,
			maxBytes: 5,
			want:     entries[:2],
		},
		"next entry exceeds limit": {
			index:    1,
			maxBytes: 4,
			want:     entries[:1],
		},
		"first entry exceeds limit": {
			index:    1,
			maxBytes: 1,
			want:     entries[:1],
		},
		"zero limit returns one entry": {
			index:    1,
			maxBytes: 0,
			want:     entries[:1],
		},
		"starts at requested index": {
			index:    2,
			maxBytes: 3,
			want:     entries[1:2],
		},
		"no entries from index": {
			index:    4,
			maxBytes: 10,
			want:     nil,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			log := raftLog{entries: entries}
			got := log.entriesFrom(tc.index, tc.maxBytes)

			if !slices.EqualFunc(got, tc.want, func(a, b Entry) bool {
				return bytes.Equal(proposeData(a), proposeData(b))
			}) {
				t.Fatalf("entriesFrom(%d, %d) = %v, want %v",
					tc.index, tc.maxBytes, got, tc.want)
			}
		})
	}
}

// proposeData returns the payload of a propose entry, nil otherwise.
func proposeData(e Entry) []byte {
	if p, ok := e.Content.(EntryPropose); ok {
		return p.Data
	}
	return nil
}
