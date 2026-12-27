package core

import (
	"errors"
	"testing"
)

func TestBecomeLeaderInitializesNextIndex(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{2, 3}}}})
	n.persistent.log = raftLog{
		entries: []Entry{
			{Index: 1, Term: 1, Content: EntryNoop{}},
			{Index: 2, Term: 2, Content: EntryNoop{}},
		},
	}
	n.becomeCandidate()
	n.becomeLeader()

	l := n.role.(*leader)
	for peer := range n.members.all() {
		if got := l.nextIndex[peer]; got != 3 {
			t.Errorf("nextIndex[%d] = %d, want 3", peer, got)
		}
	}
}

func TestTransitions(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{2, 3}}}})

	n.becomeCandidate()
	c, ok := n.role.(*candidate)
	if !ok || n.persistent.currentTerm != 1 || n.persistent.votedFor != 1 || len(c.granted) != 1 {
		t.Fatalf("candidate: role=%s term=%d", n.role.kind(), n.persistent.currentTerm)
	}

	n.becomeLeader()
	l, ok := n.role.(*leader)
	if !ok || n.lead != 1 || l.nextIndex[2] != 1 || l.matchIndex[3] != 0 {
		t.Fatalf("leader: role=%s lead=%d", n.role.kind(), n.lead)
	}

	n.becomeFollower(1, 2) // same term: vote kept
	if n.role.kind() != RoleFollower || n.lead != 2 || n.persistent.votedFor != 1 {
		t.Fatalf("follower same term: vote=%d", n.persistent.votedFor)
	}

	n.becomeFollower(3, 2) // new term: vote reset
	if n.persistent.currentTerm != 3 || n.persistent.votedFor != None {
		t.Fatalf(
			"follower new term: term=%d vote=%d",
			n.persistent.currentTerm,
			n.persistent.votedFor,
		)
	}
}

func TestNewNodeValidation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want  error
		name  string
		peers []NodeID
		id    NodeID
	}{
		{name: "ok", id: 1, peers: []NodeID{2, 3}},
		{name: "single node", id: 1},
		{name: "none id", id: None, peers: []NodeID{2}, want: ErrInvalidID},
		{name: "none peer", id: 1, peers: []NodeID{None}, want: ErrInvalidPeers},
		{name: "self in voters", id: 1, peers: []NodeID{1, 2}},
		{name: "duplicated peer", id: 1, peers: []NodeID{2, 2}, want: ErrInvalidPeers},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := NewNode(tt.id, WithState(&Persist{Config: Config{Voters: tt.peers}}))
			if !errors.Is(err, tt.want) {
				t.Fatalf("err=%v, want %v", err, tt.want)
			}
		})
	}
}

func TestNewNodeClonesPeers(t *testing.T) {
	t.Parallel()

	voters := []NodeID{2, 3}
	n, err := NewNode(1, WithState(&Persist{Config: Config{Voters: voters}}))
	if err != nil {
		t.Fatal(err)
	}
	voters[0] = 9
	if n.s.members.voters.at(0) != 2 || !n.s.members.contains(2) || n.s.members.contains(9) {
		t.Fatalf("peers aliased or membership changed: %v", n.s.members)
	}
}

func TestNewNodeRestore(t *testing.T) {
	t.Parallel()

	entries := []Entry{
		{Index: 1, Term: 1, Content: EntryNoop{}},
		{Index: 2, Term: 3, Content: EntryNoop{}},
	}
	n, err := NewNode(1,
		WithState(&Persist{
			Term:     3,
			VotedFor: 2,
			Config:   Config{Voters: []NodeID{2, 3}},
			Entries:  entries,
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	entries[0].Term = 9
	if n.s.persistent.currentTerm != 3 || n.s.persistent.votedFor != 2 {
		t.Fatalf(
			"term=%d votedFor=%d, want 3, 2",
			n.s.persistent.currentTerm,
			n.s.persistent.votedFor,
		)
	}
	if n.s.persistent.log.lastIndex() != 2 || n.s.persistent.log.termAt(1) != 1 {
		t.Fatalf("log not restored or aliased: %v", n.s.persistent.log.entries)
	}
}

func TestNewNodeInvalidEntries(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		entries []Entry
	}{
		{name: "not starting at 1", entries: []Entry{{Index: 2, Term: 1, Content: EntryNoop{}}}},
		{
			name: "gap",
			entries: []Entry{
				{Index: 1, Term: 1, Content: EntryNoop{}},
				{Index: 3, Term: 1, Content: EntryNoop{}},
			},
		},
		{
			name: "decreasing term",
			entries: []Entry{
				{Index: 1, Term: 2, Content: EntryNoop{}},
				{Index: 2, Term: 1, Content: EntryNoop{}},
			},
		},
		{
			name:    "term above hard state",
			entries: []Entry{{Index: 1, Term: 3, Content: EntryNoop{}}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := NewNode(1, WithState(&Persist{Term: 2, Entries: tt.entries}))
			if !errors.Is(err, ErrInvalidEntries) {
				t.Fatalf("err=%v, want %v", err, ErrInvalidEntries)
			}
		})
	}
}

func TestNewNodeCommitIndex(t *testing.T) {
	t.Parallel()

	entries := []Entry{
		{Index: 1, Term: 1, Content: EntryNoop{}},
		{Index: 2, Term: 1, Content: EntryNoop{}},
	}
	tests := []struct {
		name    string
		entries []Entry
		commit  Index
		wantErr bool
	}{
		{name: "default", entries: entries, commit: 0},
		{name: "within log", entries: entries, commit: 1},
		{name: "last entry", entries: entries, commit: 2},
		{name: "beyond log", entries: entries, commit: 3, wantErr: true},
		{name: "empty log", entries: nil, commit: 1, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			n, err := NewNode(1,
				WithState(&Persist{Term: 1, Entries: tt.entries}),
				WithAppliedIndex(tt.commit),
			)
			if tt.wantErr {
				if !errors.Is(err, ErrInvalidEntries) {
					t.Fatalf("err=%v, want %v", err, ErrInvalidEntries)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := n.s.volatile.commitIndex; got != tt.commit {
				t.Fatalf("commitIndex=%d, want %d", got, tt.commit)
			}
		})
	}
}

func TestNewNodeRestoreSnapshot(t *testing.T) {
	t.Parallel()

	tail := []Entry{
		{Index: 6, Term: 2, Content: EntryNoop{}},
		{Index: 7, Term: 3, Content: EntryNoop{}},
	}
	tests := []struct {
		name       string
		entries    []Entry
		applied    Index
		wantCommit Index
		wantErr    bool
	}{
		{name: "tail", entries: tail, wantCommit: 5}, // snapshot is the commit floor
		{name: "snapshot only", entries: nil, wantCommit: 5},
		{name: "applied in tail", entries: tail, applied: 6, wantCommit: 6},
		{name: "applied beyond tail", entries: tail, applied: 8, wantErr: true},
		{name: "tail not after snapshot", entries: tail[1:], wantErr: true},
		{
			name:    "tail overlaps snapshot",
			entries: []Entry{{Index: 5, Term: 2, Content: EntryNoop{}}},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			n, err := NewNode(1,
				WithState(&Persist{
					Term:          3,
					SnapshotIndex: 5,
					SnapshotTerm:  2,
					Entries:       tt.entries,
				}),
				WithAppliedIndex(tt.applied),
			)
			if tt.wantErr {
				if !errors.Is(err, ErrInvalidEntries) {
					t.Fatalf("err=%v, want %v", err, ErrInvalidEntries)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			log := n.s.persistent.log
			if log.snapshotIndex != 5 || log.termAt(5) != 2 ||
				log.lastIndex() != 5+Index(len(tt.entries)) {
				t.Fatalf(
					"log: snapshot=%d/%d last=%d",
					log.snapshotIndex,
					log.snapshotTerm,
					log.lastIndex(),
				)
			}
			if got := n.s.volatile.commitIndex; got != tt.wantCommit {
				t.Fatalf("commitIndex=%d, want %d", got, tt.wantCommit)
			}
		})
	}
}
