package core

import (
	"maps"
	"reflect"
	"testing"
)

// TestOnAppendEntries checks term handling before any log processing.
func TestOnAppendEntries(t *testing.T) {
	t.Parallel()

	entries := []Entry{{Index: 1, Term: 2, Content: EntryNoop{}}}
	tests := map[string]struct {
		term       Term
		wantLeader NodeID
		wantOut    []Output
	}{
		"stale term rejected without changing follower": {
			term:       1,
			wantLeader: None,
			wantOut: []Output{
				&Send{
					Envelope{
						From:    1,
						To:      2,
						Message: &AppendEntriesResponse{Term: 2},
					},
				},
			},
		},
		"current term records leader": {
			term:       2,
			wantLeader: 2,
			wantOut: []Output{
				&Send{
					Envelope{
						From:    1,
						To:      2,
						Message: &AppendEntriesResponse{Term: 2, Success: true, MatchIndex: 1},
					},
				},
			},
		},
		"higher term steps down and records leader": {
			term:       3,
			wantLeader: 2,
			wantOut: []Output{
				&Persist{Term: 3, Config: Config{Voters: []NodeID{2, 3}}},
				&Send{
					Envelope{
						From:    1,
						To:      2,
						Message: &AppendEntriesResponse{Term: 3, Success: true, MatchIndex: 1},
					},
				},
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{2, 3}}}})
			n.persistent.currentTerm = 2
			n.persistent.log = raftLog{entries: entries}
			got := n.step(recv(2, &AppendEntries{Term: tt.term, PrevLogIndex: 1, PrevLogTerm: 2}))
			if !reflect.DeepEqual(got, tt.wantOut) {
				t.Errorf("outputs = %#v, want %#v", got, tt.wantOut)
			}
			if n.persistent.currentTerm != max(Term(2), tt.term) || n.lead != tt.wantLeader ||
				n.role.kind() != RoleFollower || !reflect.DeepEqual(n.persistent.log.entries, entries) {
				t.Errorf("state: term=%d leader=%d role=%s log=%v", n.persistent.currentTerm,
					n.lead, n.role.kind(), n.persistent.log.entries)
			}
		})
	}
}

func TestAppendEntriesResponseProgress(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		next, match         Index
		responses           []AppendEntriesResponse
		wantNext, wantMatch Index
		wantRetries         int
	}{
		"zero success": {
			next:      1,
			responses: []AppendEntriesResponse{{Success: true}},
			wantNext:  1,
		},
		"success": {
			next:      3,
			responses: []AppendEntriesResponse{{Success: true, MatchIndex: 2}},
			wantNext:  3,
			wantMatch: 2,
		},
		"reordered successes": {
			next: 3,
			responses: []AppendEntriesResponse{
				{Success: true, MatchIndex: 2},
				{Success: true, MatchIndex: 1},
				{Success: true, MatchIndex: 2},
			},
			wantNext:  3,
			wantMatch: 2,
		},
		// No hint (ConflictIndex 0): fall back to just after the confirmed prefix at once.
		"repeated rejections without hint": {
			next:        3,
			responses:   []AppendEntriesResponse{{}, {}, {}},
			wantNext:    1,
			wantRetries: 1,
		},
		// Follower log too short: retry right after its last entry.
		"rejection with short log hint": {
			next:        3,
			responses:   []AppendEntriesResponse{{ConflictIndex: 2}},
			wantNext:    2,
			wantRetries: 1,
		},
		// Follower conflicts with term 1, which the leader holds up to index 1: both logs
		// agree through index 1, so retry at 2 rather than at the follower's ConflictIndex.
		"rejection with conflict term known by leader": {
			next:        3,
			responses:   []AppendEntriesResponse{{ConflictIndex: 1, ConflictTerm: 1}},
			wantNext:    2,
			wantRetries: 1,
		},
		"rejection after success": {
			next:      3,
			responses: []AppendEntriesResponse{{Success: true, MatchIndex: 2}, {}},
			wantNext:  3,
			wantMatch: 2,
		},
		"confirmed lower bound": {
			next:        3,
			match:       1,
			responses:   []AppendEntriesResponse{{}, {}},
			wantNext:    2,
			wantMatch:   1,
			wantRetries: 1,
		},
		"ack beyond log": {
			next:      3,
			responses: []AppendEntriesResponse{{Success: true, MatchIndex: 3}},
			wantNext:  3,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			n := leaderAt(2)
			n.persistent.log = raftLog{
				entries: []Entry{
					{Index: 1, Term: 1, Content: EntryNoop{}},
					{Index: 2, Term: 2, Content: EntryNoop{}},
				},
			}
			l := n.role.(*leader)
			l.nextIndex[2], l.matchIndex[2] = tt.next, tt.match
			retries := 0
			for _, response := range tt.responses {
				response.Term = 2
				out := n.onAppendEntriesResponse(2, &response)
				retries += len(out)
				for _, output := range out {
					send := output.(*Send)
					m := send.Message.(*AppendEntries)
					if send.To != 2 || m.PrevLogIndex != l.nextIndex[2]-1 ||
						!m.hasContiguousEntries() {
						t.Fatalf("invalid targeted retry: %+v", send)
					}
				}
			}
			if l.nextIndex[2] != tt.wantNext || l.matchIndex[2] != tt.wantMatch ||
				retries != tt.wantRetries {
				t.Fatalf(
					"next=%d match=%d retries=%d; want %d %d %d",
					l.nextIndex[2], l.matchIndex[2], retries,
					tt.wantNext, tt.wantMatch, tt.wantRetries,
				)
			}
		})
	}
}

func TestAdvanceCommit(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		peers        []NodeID
		terms        []Term
		matches      map[NodeID]Index
		commit, want Index
	}{
		"last entry with leader majority": {
			peers:   []NodeID{2, 3},
			terms:   []Term{1, 2},
			matches: map[NodeID]Index{2: 2},
			want:    2,
		},
		"no majority": {
			peers: []NodeID{2, 3},
			terms: []Term{2},
		},
		"five nodes majority": {
			peers:   []NodeID{2, 3, 4, 5},
			terms:   []Term{1, 2},
			matches: map[NodeID]Index{2: 2, 3: 2},
			want:    2,
		},
		"five nodes insufficient": {
			peers:   []NodeID{2, 3, 4, 5},
			terms:   []Term{2},
			matches: map[NodeID]Index{2: 1},
		},
		"old term cannot commit directly": {
			peers:   []NodeID{2, 3},
			terms:   []Term{1},
			matches: map[NodeID]Index{2: 1, 3: 1},
		},
		"commit never decreases": {
			peers:  []NodeID{2, 3},
			terms:  []Term{1, 2},
			commit: 1,
			want:   1,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: tt.peers}}})
			n.persistent.currentTerm = 2
			for i, term := range tt.terms {
				n.persistent.log.appendEntries(
					[]Entry{{Index: Index(i + 1), Term: term, Content: EntryNoop{}}},
				)
			}
			n.becomeLeader()
			n.volatile.commitIndex = tt.commit
			l := n.role.(*leader)
			maps.Copy(l.matchIndex, tt.matches)
			n.advanceCommit()
			if n.volatile.commitIndex != tt.want {
				t.Fatalf("commit = %d, want %d", n.volatile.commitIndex, tt.want)
			}
		})
	}
}

func TestAdvanceCommitNonLeader(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, &options{})
	n.persistent.currentTerm = 2
	n.persistent.log.appendEntries([]Entry{{Index: 1, Term: 2, Content: EntryNoop{}}})
	n.advanceCommit()
	if n.volatile.commitIndex != 0 {
		t.Fatal("non-leader advanced commit")
	}
}

func TestAppendEntriesResponseAdvancesCommit(t *testing.T) {
	t.Parallel()

	n := leaderAt(2)
	n.persistent.log.appendEntries([]Entry{{Index: 2, Term: 2, Content: EntryNoop{}}})
	n.step(recv(2, &AppendEntriesResponse{
		Term: 2, Success: true, MatchIndex: 2,
	}))
	if n.volatile.commitIndex != 2 {
		t.Fatalf("commit = %d, want 2", n.volatile.commitIndex)
	}
}

func TestHeartbeat(t *testing.T) {
	t.Parallel()

	a := Entry{Index: 1, Term: 1, Content: EntryNoop{}}
	b := Entry{Index: 2, Term: 2, Content: EntryNoop{}}
	c := Entry{Index: 3, Term: 2, Content: EntryNoop{}}
	tests := map[string]struct {
		entries []Entry
		next    map[NodeID]Index
		commit  Index
		want    map[NodeID]AppendEntries
	}{
		"empty log": {
			next: map[NodeID]Index{2: 1, 3: 1},
			want: map[NodeID]AppendEntries{2: {Term: 3}, 3: {Term: 3}},
		},
		"up to date": {
			entries: []Entry{a, b, c},
			next:    map[NodeID]Index{2: 4, 3: 4},
			commit:  2,
			want: map[NodeID]AppendEntries{
				2: {Term: 3, PrevLogIndex: 3, PrevLogTerm: 2, LeaderCommit: 2, Entries: []Entry{}},
				3: {Term: 3, PrevLogIndex: 3, PrevLogTerm: 2, LeaderCommit: 2, Entries: []Entry{}},
			},
		},
		"different follower positions": {
			entries: []Entry{a, b, c},
			next:    map[NodeID]Index{2: 1, 3: 2},
			commit:  1,
			want: map[NodeID]AppendEntries{
				2: {Term: 3, Entries: []Entry{a, b, c}, LeaderCommit: 1},
				3: {
					Term:         3,
					PrevLogIndex: 1,
					PrevLogTerm:  1,
					Entries:      []Entry{b, c},
					LeaderCommit: 1,
				},
			},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			n := leaderAt(3)
			n.persistent.log = raftLog{entries: tt.entries}
			n.volatile.commitIndex = tt.commit
			n.role.(*leader).nextIndex = tt.next
			got := n.heartbeat()
			want := make([]Output, 0, n.members.len())
			for peer := range n.members.all() {
				m := tt.want[peer]
				want = append(want, n.send(peer, &m))
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("heartbeat = %+v, want %+v", got, want)
			}
			for _, out := range got {
				m := out.(*Send).Message.(*AppendEntries)
				if !m.hasContiguousEntries() {
					t.Errorf("noncontiguous message: %+v", m)
				}
			}
		})
	}
}

func TestHeartbeatInvalidNextIndex(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		next map[NodeID]Index
	}{
		"missing": {
			next: map[NodeID]Index{},
		},
		"zero": {
			next: map[NodeID]Index{2: 0},
		},
		"beyond end": {
			next: map[NodeID]Index{2: 3},
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			n := leaderAt(2)
			n.persistent.log = raftLog{entries: []Entry{{Index: 1, Term: 1, Content: EntryNoop{}}}}
			n.role.(*leader).nextIndex = tt.next
			defer func() {
				if got := recover(); got != "graft: follower nextIndex out of bounds" {
					t.Errorf("panic = %v, want nextIndex bounds panic", got)
				}
			}()
			n.heartbeat()
		})
	}
}

func TestSendAppendEntriesPanicsOnNonContiguousLog(t *testing.T) {
	t.Parallel()

	n := leaderAt(2)
	n.persistent.log = raftLog{
		entries: []Entry{
			{Index: 1, Term: 2, Content: EntryNoop{}},
			{Index: 3, Term: 2, Content: EntryNoop{}},
		},
	}
	defer func() {
		if got := recover(); got != "graft: leader has non contiguous log entries" {
			t.Errorf("panic = %v, want non-contiguous log panic", got)
		}
	}()
	n.sendAppendEntries(2, 2, 0)
}

func TestAppendEntriesResponseIgnored(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		from     NodeID
		term     Term
		follower bool
	}{
		"unknown peer": {from: 99, term: 2},
		"old term":     {from: 2, term: 1},
		"not leader":   {from: 2, term: 2, follower: true},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			n := leaderAt(2)
			l := n.role.(*leader)
			if tt.follower {
				n.becomeFollower(2, 3)
			}
			out := n.onAppendEntriesResponse(tt.from, &AppendEntriesResponse{Term: tt.term})
			if len(out) != 0 || len(l.recentActive) != 0 ||
				l.nextIndex[2] != 2 || len(l.nextIndex) != 2 {
				t.Fatal("ignored response changed replication or activity tracking")
			}
		})
	}
}

func TestHeartbeatNonLeader(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{2, 3}}}})
	if got := n.heartbeat(); got != nil {
		t.Fatalf("follower heartbeat = %+v, want nil", got)
	}
}

// Figure 8 (§5.4.2): an entry from an earlier term on a majority is not committed by
// counting replicas; it commits only with a current-term entry after it.
func TestFigure8OldTermEntryNotCommittedByCount(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, &options{persist: Persist{Config: Config{Voters: []NodeID{2, 3}}}})
	n.persistent.log = raftLog{entries: []Entry{{Index: 1, Term: 2, Content: EntryNoop{}}}}
	n.persistent.currentTerm = 3
	n.becomeCandidate() // term 4
	n.becomeLeader()

	// Old entry now on a majority (self + 2): still not committed.
	for _, o := range n.step(recv(2, &AppendEntriesResponse{Term: 4, MatchIndex: 1, Success: true})) {
		if _, ok := o.(*Commit); ok {
			t.Fatalf("committed an earlier-term entry by counting: %+v", o)
		}
	}
	if n.volatile.commitIndex != 0 {
		t.Fatalf("commitIndex = %d, want 0", n.volatile.commitIndex)
	}

	// A current-term entry on a majority commits it, and the old entry with it.
	n.step(&Propose{Data: []byte("x")})
	n.step(recv(2, &AppendEntriesResponse{Term: 4, MatchIndex: 2, Success: true}))
	if n.volatile.commitIndex != 2 {
		t.Fatalf("commitIndex = %d, want 2", n.volatile.commitIndex)
	}
}

// A follower that diverged over several terms catches up in one round trip per
// conflicting term, instead of one per conflicting entry.
func TestConflictHintCatchUp(t *testing.T) {
	t.Parallel()

	withTerms := func(terms ...Term) raftLog {
		entries := make([]Entry, len(terms))
		for i, term := range terms {
			entries[i] = Entry{Index: Index(i + 1), Term: term, Content: EntryNoop{}}
		}
		return raftLog{entries: entries}
	}
	leaderNode := leaderAt(6)
	leaderNode.persistent.log = withTerms(1, 1, 4, 4, 4, 4, 5, 5, 5, 5)
	l := leaderNode.role.(*leader)
	l.nextIndex[2] = leaderNode.persistent.log.lastIndex() + 1
	follower := newNodeState(2, &options{persist: Persist{Config: Config{Voters: []NodeID{1, 3}}}})
	follower.persistent.log = withTerms(1, 1, 2, 2, 2, 3, 3, 3, 3, 3, 3, 3)

	// Expected: prev=10 rejected (term 3 starts at 6), prev=5 rejected (term 2 starts
	// at 3), prev=2 accepted. Without hints it would take 9 round trips.
	request, _ := leaderNode.sendAppendEntries(2, l.nextIndex[2], 0).(*Send)
	rounds := 0
	for request != nil {
		rounds++
		var response *AppendEntriesResponse
		for _, o := range follower.onAppendEntries(1, request.Message.(*AppendEntries)) {
			if s, ok := o.(*Send); ok {
				response = s.Message.(*AppendEntriesResponse)
			}
		}
		request = nil
		for _, o := range leaderNode.onAppendEntriesResponse(2, response) {
			request = o.(*Send)
		}
	}
	if rounds != 3 {
		t.Errorf("rounds = %d, want 3", rounds)
	}
	if !reflect.DeepEqual(follower.persistent.log.entries, leaderNode.persistent.log.entries) {
		t.Errorf("follower log = %v, want %v",
			follower.persistent.log.entries, leaderNode.persistent.log.entries)
	}
}
