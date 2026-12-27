package core

import (
	"reflect"
	"slices"
	"testing"
)

func TestAppendEntriesPartialRPCDoesNotDecreaseCommit(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, &options{})
	entries := []Entry{
		{Index: 1, Term: 1, Content: EntryNoop{}},
		{Index: 2, Term: 1, Content: EntryNoop{}},
		{Index: 3, Term: 1, Content: EntryNoop{}},
	}
	n.persistent.log = raftLog{entries: slices.Clone(entries)}
	n.volatile.commitIndex = 2

	// The leader has committed through 3, but this batch only confirms entry 1.
	// Preserve the already committed prefix without committing the unconfirmed tail.
	if resp := n.appendEntries(&AppendEntries{
		Entries:      entries[:1],
		LeaderCommit: 3,
	}); !resp.Success {
		t.Fatal("rejected a valid partial RPC")
	}
	if got := n.volatile.commitIndex; got != 2 {
		t.Fatalf("commitIndex = %d, want 2", got)
	}
	if !reflect.DeepEqual(n.persistent.log.entries, entries) {
		t.Fatal("partial RPC changed the matching log")
	}
}

func TestAppendEntriesPanicsOnCommittedConflict(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, &options{})
	n.persistent.log = raftLog{entries: []Entry{{Index: 1, Term: 1, Content: EntryNoop{}}}}
	n.volatile.commitIndex = 1
	defer func() {
		if recover() == nil {
			t.Fatal("no panic on committed conflict")
		}
	}()
	n.appendEntries(&AppendEntries{Entries: []Entry{{Index: 1, Term: 2, Content: EntryNoop{}}}})
}

func TestAppendEntriesRejectsInvalidIndices(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		entries []Entry
	}{
		"reversed": {
			entries: []Entry{
				{Index: 3, Term: 2, Content: EntryNoop{}},
				{Index: 2, Term: 2, Content: EntryNoop{}},
			},
		},
		"gap": {
			entries: []Entry{
				{Index: 2, Term: 2, Content: EntryNoop{}},
				{Index: 4, Term: 2, Content: EntryNoop{}},
			},
		},
		"duplicate": {
			entries: []Entry{
				{Index: 2, Term: 2, Content: EntryNoop{}},
				{Index: 2, Term: 2, Content: EntryNoop{}},
			},
		},
		"zero": {
			entries: []Entry{{Index: 0, Term: 2, Content: EntryNoop{}}},
		},
		"overlaps prefix": {
			entries: []Entry{{Index: 1, Term: 2, Content: EntryNoop{}}},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			n := newNodeState(1, &options{})
			wantLog := []Entry{
				{Index: 1, Term: 1, Content: EntryNoop{}},
				{Index: 2, Term: 1, Content: EntryNoop{}},
			}
			n.persistent.log = raftLog{entries: slices.Clone(wantLog)}
			n.volatile.commitIndex = 1

			if resp := n.appendEntries(&AppendEntries{
				PrevLogIndex: 1,
				PrevLogTerm:  1,
				Entries:      tt.entries,
				LeaderCommit: 3,
			}); resp.Success {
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
	a := Entry{Index: 1, Term: 1, Content: EntryNoop{}}
	b := Entry{Index: 2, Term: 1, Content: EntryNoop{}}
	c := Entry{Index: 2, Term: 2, Content: EntryNoop{}}
	d := Entry{Index: 3, Term: 2, Content: EntryNoop{}}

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
			log: []Entry{a, b, {Index: 3, Term: 1, Content: EntryNoop{}}},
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

			n := newNodeState(1, &options{})
			n.persistent.log = raftLog{entries: slices.Clone(tt.log)}
			n.volatile.commitIndex = tt.commit
			if resp := n.appendEntries(&tt.message); resp.Success != tt.wantOK {
				t.Fatalf("success = %v, want %v", resp.Success, tt.wantOK)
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

func TestStepPersistsAppendedEntriesFirst(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{2, 3}}}})
	entries := []Entry{
		{Index: 1, Term: 1, Content: EntryNoop{}},
		{Index: 2, Term: 1, Content: EntryNoop{}},
	}
	got := n.step(recv(2, &AppendEntries{Term: 1, Entries: entries}))

	want := []Output{
		&Persist{Term: 1, Config: Config{Voters: []NodeID{2, 3}}, Entries: entries},
		n.send(2, &AppendEntriesResponse{Term: 1, MatchIndex: 2, Success: true}),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestStepNoPersistForDuplicateEntries(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{2, 3}}}})
	m := &AppendEntries{Term: 1, Entries: []Entry{{Index: 1, Term: 1, Content: EntryNoop{}}}}
	n.step(recv(2, m))
	for _, o := range n.step(recv(2, m)) {
		if _, ok := o.(*Persist); ok {
			t.Fatalf("unexpected PersistEntries for a duplicate: %+v", o)
		}
	}
}

func TestStepPersistsFromConflict(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{2, 3}}}})
	n.step(
		recv(
			2,
			&AppendEntries{
				Term: 1,
				Entries: []Entry{
					{Index: 1, Term: 1, Content: EntryNoop{}},
					{Index: 2, Term: 1, Content: EntryNoop{}},
				},
			},
		),
	)
	n.step(recv(3, &AppendEntries{Term: 2}))
	got := n.step(recv(3, &AppendEntries{
		Term:         2,
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries:      []Entry{{Index: 2, Term: 2, Content: EntryNoop{}}},
	}))

	p, ok := got[0].(*Persist)
	want := []Entry{{Index: 2, Term: 2, Content: EntryNoop{}}}
	if !ok || !reflect.DeepEqual(p.Entries, want) {
		t.Fatalf("got %+v, want PersistEntries %+v", got[0], want)
	}
}

func TestPersistEntriesDoNotAliasLog(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{2, 3}}}})
	m := &AppendEntries{Entries: []Entry{{Index: 1, Term: 0, Content: EntryNoop{}}}}
	got := n.step(recv(2, m))
	got[0].(*Persist).Entries[0].Term = 9
	if n.persistent.log.termAt(1) != 0 {
		t.Fatal("PersistEntries aliases the log")
	}
}

func TestStepFollowerEmitsCommitOnAdvance(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{2, 3}}}})
	m := &AppendEntries{
		Term:         1,
		Entries:      []Entry{{Index: 1, Term: 1, Content: EntryNoop{}}},
		LeaderCommit: 1,
	}
	got := n.step(recv(2, m))
	if want := (&Commit{Index: 1, Entries: m.Entries}); !reflect.DeepEqual(got[len(got)-1], want) {
		t.Fatalf("last output = %+v, want %+v", got[len(got)-1], want)
	}

	// Same commit index again: nothing new to apply.
	for _, o := range n.step(recv(2, m)) {
		if _, ok := o.(*Commit); ok {
			t.Fatalf("unexpected Commit without advance: %+v", o)
		}
	}
}

func TestAppendEntriesConflictHint(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name      string
		prevIndex Index
		prevTerm  Term
		wantIndex Index
		wantTerm  Term
	}{
		{"too short", 10, 3, 7, 0},
		{"term mismatch", 5, 3, 3, 2},
	} {
		n := newNodeState(1, &options{})
		n.persistent.log = log112223()
		resp := n.appendEntries(&AppendEntries{
			PrevLogIndex: tt.prevIndex,
			PrevLogTerm:  tt.prevTerm,
		})
		if resp.Success || resp.ConflictIndex != tt.wantIndex || resp.ConflictTerm != tt.wantTerm {
			t.Errorf(
				"%s: success=%v hint=(%d, %d), want false (%d, %d)",
				tt.name,
				resp.Success,
				resp.ConflictIndex,
				resp.ConflictTerm,
				tt.wantIndex,
				tt.wantTerm,
			)
		}
	}
}
