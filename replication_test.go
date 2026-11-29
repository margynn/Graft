package graft

import (
	"reflect"
	"slices"
	"testing"
)

func TestAppendEntriesPartialRPCDoesNotDecreaseCommit(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, nil, 0)
	entries := []Entry{
		{Index: 1, Term: 1},
		{Index: 2, Term: 1},
		{Index: 3, Term: 1},
	}
	n.persistent.log = raftLog{entries: slices.Clone(entries)}
	n.volatile.commitIndex = 2

	// The leader has committed through 3, but this batch only confirms entry 1.
	// Preserve the already committed prefix without committing the unconfirmed tail.
	if !n.appendEntries(&AppendEntries{
		Entries:      entries[:1],
		LeaderCommit: 3,
	}) {
		t.Fatal("rejected a valid partial RPC")
	}
	if got := n.volatile.commitIndex; got != 2 {
		t.Fatalf("commitIndex = %d, want 2", got)
	}
	if !reflect.DeepEqual(n.persistent.log.entries, entries) {
		t.Fatal("partial RPC changed the matching log")
	}
}

func TestAppendEntriesRejectsInvalidIndices(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		entries []Entry
	}{
		"reversed": {
			entries: []Entry{{Index: 3, Term: 2}, {Index: 2, Term: 2}},
		},
		"gap": {
			entries: []Entry{{Index: 2, Term: 2}, {Index: 4, Term: 2}},
		},
		"duplicate": {
			entries: []Entry{{Index: 2, Term: 2}, {Index: 2, Term: 2}},
		},
		"zero": {
			entries: []Entry{{Index: 0, Term: 2}},
		},
		"overlaps prefix": {
			entries: []Entry{{Index: 1, Term: 2}},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			n := newNodeState(1, nil, 0)
			wantLog := []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}}
			n.persistent.log = raftLog{entries: slices.Clone(wantLog)}
			n.volatile.commitIndex = 1

			if n.appendEntries(&AppendEntries{
				PrevLogIndex: 1,
				PrevLogTerm:  1,
				Entries:      tt.entries,
				LeaderCommit: 3,
			}) {
				t.Fatal("accepted invalid indices")
			}
			if !reflect.DeepEqual(n.persistent.log.entries, wantLog) {
				t.Errorf("log changed: got %+v, want %+v", n.persistent.log.entries, wantLog)
			}
			if n.volatile.commitIndex != 1 {
				t.Errorf("commit changed: got %d, want 1", n.volatile.commitIndex)
			}
		})
	}
}

func TestAppendEntries(t *testing.T) {
	t.Parallel()
	a := Entry{Index: 1, Term: 1}
	b := Entry{Index: 2, Term: 1}
	c := Entry{Index: 2, Term: 2}
	d := Entry{Index: 3, Term: 2}

	tests := map[string]struct {
		log        []Entry
		commit     Index
		message    AppendEntries
		wantOK     bool
		wantLog    []Entry
		wantCommit Index
	}{
		"empty heartbeat": {
			wantOK: true,
		},
		"append to empty": {
			message: AppendEntries{
				Entries: []Entry{a, b},
			},
			wantOK:  true,
			wantLog: []Entry{a, b},
		},
		"last entry heartbeat": {
			log: []Entry{a, b},
			message: AppendEntries{
				PrevLogIndex: 2,
				PrevLogTerm:  1,
			},
			wantOK:  true,
			wantLog: []Entry{a, b},
		},
		"missing previous entry": {
			log: []Entry{a},
			message: AppendEntries{
				PrevLogIndex: 2,
				PrevLogTerm:  1,
			},
			wantLog: []Entry{a},
		},
		"previous term mismatch": {
			log: []Entry{a},
			message: AppendEntries{
				PrevLogIndex: 1,
				PrevLogTerm:  2,
			},
			wantLog: []Entry{a},
		},
		"invalid base term": {
			message: AppendEntries{
				PrevLogTerm: 1,
			},
		},
		"replace conflicting suffix": {
			log: []Entry{a, b, {Index: 3, Term: 1}},
			message: AppendEntries{
				PrevLogIndex: 1,
				PrevLogTerm:  1,
				Entries:      []Entry{c, d},
			},
			wantOK:  true,
			wantLog: []Entry{a, c, d},
		},
		"repeated entries preserve suffix": {
			log: []Entry{a, c, d},
			message: AppendEntries{
				Entries: []Entry{a, c},
			},
			wantOK:  true,
			wantLog: []Entry{a, c, d},
		},
		"heartbeat bounds commit": {
			log: []Entry{a, b},
			message: AppendEntries{
				PrevLogIndex: 1,
				PrevLogTerm:  1,
				LeaderCommit: 2,
			},
			wantOK:     true,
			wantLog:    []Entry{a, b},
			wantCommit: 1,
		},
		"entries bound commit": {
			log: []Entry{a, b, d},
			message: AppendEntries{
				Entries:      []Entry{a, b},
				LeaderCommit: 3,
			},
			wantOK:     true,
			wantLog:    []Entry{a, b, d},
			wantCommit: 2,
		},
		"leader bounds commit": {
			message: AppendEntries{
				Entries:      []Entry{a, b},
				LeaderCommit: 1,
			},
			wantOK:     true,
			wantLog:    []Entry{a, b},
			wantCommit: 1,
		},
		"commit never decreases": {
			log:    []Entry{a, b},
			commit: 2,
			message: AppendEntries{
				LeaderCommit: 1,
			},
			wantOK:     true,
			wantLog:    []Entry{a, b},
			wantCommit: 2,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			n := newNodeState(1, nil, 0)
			n.persistent.log = raftLog{entries: slices.Clone(tt.log)}
			n.volatile.commitIndex = tt.commit
			if got := n.appendEntries(&tt.message); got != tt.wantOK {
				t.Fatalf("success = %v, want %v", got, tt.wantOK)
			}
			if !reflect.DeepEqual(n.persistent.log.entries, tt.wantLog) {
				t.Errorf("log = %+v, want %+v", n.persistent.log.entries, tt.wantLog)
			}
			if n.volatile.commitIndex != tt.wantCommit {
				t.Errorf("commit = %d, want %d", n.volatile.commitIndex, tt.wantCommit)
			}
		})
	}
}
