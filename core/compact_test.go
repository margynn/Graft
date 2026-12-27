package core

import (
	"reflect"
	"testing"
)

// outputsOf returns the outputs of type T, in order.
func outputsOf[T Output](out []Output) []T {
	var got []T
	for _, o := range out {
		if t, ok := o.(T); ok {
			got = append(got, t)
		}
	}
	return got
}

// followerWith returns a follower of leader 2 at term 1, holding entries 1..last
// (term 1), committed up to commit, asking for a Snapshot past threshold bytes.
func followerWith(last, commit Index, threshold uint64) *nodeState {
	entries := make([]Entry, 0, last)
	for i := Index(1); i <= last; i++ {
		entries = append(entries, Entry{
			Index:   i,
			Term:    1,
			Content: EntryPropose{Data: []byte("x")},
		})
	}
	n := newNodeState(1, &options{
		persist:       Persist{Term: 1, Config: Config{Voters: []NodeID{2, 3}}, Entries: entries},
		commit:        commit,
		snapshotBytes: threshold,
	})
	n.becomeFollower(1, 2)
	return n
}

// heartbeat commits up to commit on a follower already holding the entries.
func heartbeat(last, commit Index) *Receive {
	return recv(2, &AppendEntries{
		Term:         1,
		PrevLogIndex: last,
		PrevLogTerm:  1,
		LeaderCommit: commit,
		Entries:      []Entry{},
	})
}

// ---- Snapshot / Snapshotted ----

func TestSnapshotAskedWhenCommitAdvancesPastThreshold(t *testing.T) {
	t.Parallel()

	n := followerWith(3, 1, 1)
	got := n.step(heartbeat(3, 3))

	// Last, after the Commit: the snapshot covers what the caller applied.
	if _, ok := got[len(got)-1].(*Snapshot); !ok {
		t.Fatalf("last output = %+v, want *Snapshot", got[len(got)-1])
	}
	if len(outputsOf[*Commit](got)) != 1 {
		t.Fatalf("outputs = %+v, want one Commit", got)
	}
	if !n.volatile.isSnapshotting {
		t.Fatal("isSnapshotting = false, want true")
	}
}

func TestSnapshotNotAsked(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		node  func() *nodeState
		input Input
	}{
		{
			name:  "no threshold",
			node:  func() *nodeState { return followerWith(3, 1, 0) },
			input: heartbeat(3, 3),
		},
		{
			name:  "log under threshold",
			node:  func() *nodeState { return followerWith(3, 1, 1<<20) },
			input: heartbeat(3, 3),
		},
		{
			name:  "commit does not advance",
			node:  func() *nodeState { return followerWith(3, 3, 1) },
			input: heartbeat(3, 3),
		},
		{
			name: "one already in flight",
			node: func() *nodeState {
				n := followerWith(3, 1, 1)
				n.volatile.isSnapshotting = true
				return n
			},
			input: heartbeat(3, 3),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if got := outputsOf[*Snapshot](tt.node().step(tt.input)); len(got) != 0 {
				t.Fatalf("got %d Snapshot, want none", len(got))
			}
		})
	}
}

func TestSnapshottedSuccessCompacts(t *testing.T) {
	t.Parallel()

	n := followerWith(3, 3, 1)
	n.volatile.isSnapshotting = true
	got := n.step(&Snapshotted{Index: 2, Success: true})

	if n.volatile.isSnapshotting {
		t.Fatal("isSnapshotting = true, want false")
	}
	if n.persistent.log.snapshotIndex != 2 || n.persistent.log.snapshotTerm != 1 {
		t.Fatalf("snapshot = %d@%d, want 2@1",
			n.persistent.log.snapshotIndex, n.persistent.log.snapshotTerm)
	}
	// The base Persist carries the retained tail.
	want := []Output{&Persist{
		Term:          1,
		VotedFor:      None,
		SnapshotIndex: 2,
		SnapshotTerm:  1,
		Config:        Config{Voters: []NodeID{2, 3}},
		Entries:       []Entry{{Index: 3, Term: 1, Content: EntryPropose{Data: []byte("x")}}},
	}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestSnapshottedDoesNotCompact(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   *Snapshotted
	}{
		{name: "failure", in: &Snapshotted{Index: 2, Success: false}},
		{name: "uncommitted", in: &Snapshotted{Index: 3, Success: true}},
		{name: "already compacted", in: &Snapshotted{Index: 0, Success: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			n := followerWith(3, 2, 1)
			n.volatile.isSnapshotting = true
			if got := n.step(tt.in); len(got) != 0 {
				t.Fatalf("got %+v, want no output", got)
			}
			if n.volatile.isSnapshotting {
				t.Fatal("isSnapshotting = true, want false: the request ended")
			}
			if n.persistent.log.snapshotIndex != 0 {
				t.Fatalf("snapshotIndex = %d, want 0", n.persistent.log.snapshotIndex)
			}
		})
	}
}

func TestSnapshotAskedAgainAtNextCommitAfterFailure(t *testing.T) {
	t.Parallel()

	n := followerWith(3, 1, 1)
	n.volatile.isSnapshotting = true
	n.step(&Snapshotted{Index: 0, Success: false})

	if got := outputsOf[*Snapshot](n.step(&Tick{})); len(got) != 0 {
		t.Fatal("asked again without a commit")
	}
	if got := outputsOf[*Snapshot](n.step(heartbeat(3, 2))); len(got) != 1 {
		t.Fatalf("got %d Snapshot at the next commit, want 1", len(got))
	}
}

// ---- InstallSnapshot / Restore / Restored ----

func installSnapshot(index Index, term Term) *Receive {
	return recv(2, &InstallSnapshot{
		Term:              1,
		LeaderID:          2,
		LastIncludedIndex: index,
		LastIncludedTerm:  term,
	})
}

func TestInstallSnapshotAsksRestoreOnly(t *testing.T) {
	t.Parallel()

	n := followerWith(2, 2, 0)
	got := n.step(installSnapshot(10, 1))

	// Nothing changes before Restored: no Persist, no Commit, no answer to the leader.
	want := []Output{&Restore{From: 2, Index: 10}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if n.volatile.restoring == nil || n.volatile.restoring.LastIncludedTerm != 1 {
		t.Fatalf("restoring = %+v, want non-nil@1", n.volatile.restoring)
	}
	if n.persistent.log.snapshotIndex != 0 || n.volatile.commitIndex != 2 {
		t.Fatalf("snapshot %d, commit %d: want log and commit unchanged",
			n.persistent.log.snapshotIndex, n.volatile.commitIndex)
	}
}

func TestInstallSnapshotIgnoredWhileRestoring(t *testing.T) {
	t.Parallel()

	n := followerWith(2, 2, 0)
	n.step(installSnapshot(10, 1))

	// The leader resends, possibly a newer one: finish the restore in flight first.
	for _, index := range []Index{10, 20} {
		if got := n.step(installSnapshot(index, 1)); len(got) != 0 {
			t.Fatalf("InstallSnapshot %d: got %+v, want no output", index, got)
		}
	}
}

func TestInstallSnapshotAlreadyCommittedAnswersNow(t *testing.T) {
	t.Parallel()

	n := followerWith(3, 3, 0)
	got := n.step(installSnapshot(2, 1))

	want := []Output{n.send(2, &InstallSnapshotResponse{Term: 1, LastIncludedIndex: 2})}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if n.volatile.restoring != nil {
		t.Fatal("restoring != nil, want nil")
	}
}

func TestRestoredSuccessInstallsThenAnswers(t *testing.T) {
	t.Parallel()

	n := followerWith(2, 2, 0)
	n.step(installSnapshot(10, 1))
	got := n.step(&Restored{Index: 10, Success: true})

	// Persist first (durable before answering), then the answer, then the Commit.
	want := []Output{
		&Persist{
			Term:          1,
			VotedFor:      None,
			SnapshotIndex: 10,
			SnapshotTerm:  1,
			Config:        Config{Voters: []NodeID{2, 3}},
			Entries:       nil,
		},
		n.send(2, &InstallSnapshotResponse{Term: 1, LastIncludedIndex: 10}),
		&Commit{Index: 10, Entries: nil}, // restored, nothing left to apply
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if n.volatile.restoring != nil {
		t.Fatal("restoring != nil, want nil")
	}
}

func TestRestoredFailureDropsIt(t *testing.T) {
	t.Parallel()

	n := followerWith(2, 2, 0)
	n.step(installSnapshot(10, 1))
	if got := n.step(&Restored{Index: 10, Success: false}); len(got) != 0 {
		t.Fatalf("got %+v, want no output", got)
	}
	if n.volatile.restoring != nil || n.persistent.log.snapshotIndex != 0 {
		t.Fatal("want restore dropped and log unchanged")
	}

	// The leader resends: restored again.
	if got := outputsOf[*Restore](n.step(installSnapshot(10, 1))); len(got) != 1 {
		t.Fatalf("got %d Restore after resend, want 1", len(got))
	}
}

func TestRestoredNotAsked(t *testing.T) {
	t.Parallel()

	n := followerWith(2, 2, 0)
	if got := n.step(&Restored{Index: 10, Success: true}); len(got) != 0 {
		t.Fatalf("got %+v, want no output", got)
	}
	if n.persistent.log.snapshotIndex != 0 {
		t.Fatalf("snapshotIndex = %d, want 0", n.persistent.log.snapshotIndex)
	}
}

func TestRestoredAfterCatchUpDoesNotInstall(t *testing.T) {
	t.Parallel()

	n := followerWith(2, 2, 0)
	n.step(installSnapshot(10, 1))
	n.volatile.commitIndex = 12 // a new leader caught us up by AppendEntries meanwhile

	got := n.step(&Restored{Index: 10, Success: true})
	want := []Output{n.send(2, &InstallSnapshotResponse{Term: 1, LastIncludedIndex: 10})}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if n.persistent.log.snapshotIndex != 0 {
		t.Fatalf("snapshotIndex = %d, want 0: the log must not go back",
			n.persistent.log.snapshotIndex)
	}
}

func TestRestoredWithoutLeaderInstallsSilently(t *testing.T) {
	t.Parallel()

	n := followerWith(2, 2, 0)
	n.step(installSnapshot(10, 1))
	n.lead = None // leader lost while restoring

	got := n.step(&Restored{Index: 10, Success: true})
	if len(outputsOf[*Send](got)) != 0 {
		t.Fatalf("got %+v, want no Send: no leader to answer", got)
	}
	if n.persistent.log.snapshotIndex != 10 || n.volatile.commitIndex != 10 {
		t.Fatalf("snapshot %d, commit %d: want 10, 10",
			n.persistent.log.snapshotIndex, n.volatile.commitIndex)
	}
}
