package graft

import (
	"reflect"
	"testing"
)

func tickUntil(n *nodeState) []Output {
	for range 2 * ElectionTicks {
		if out := n.step(&Tick{}); out != nil {
			return out
		}
	}
	return nil
}

func TestElectionTimeoutStartsPreVote(t *testing.T) {
	t.Parallel()

	// Pre-vote first: term and vote unchanged, so no PersistState.
	n := newNodeState(1, []NodeID{2, 3}, 0)
	got := tickUntil(n)

	pv := &PreVote{
		Term: 1,
	}
	want := []Output{
		n.send(2, pv),
		n.send(3, pv),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if n.role.kind() != RolePreCandidate || n.persistent.currentTerm != 0 {
		t.Fatalf("role=%s term=%d", n.role.kind(), n.persistent.currentTerm)
	}
}

func TestSingleNodeBecomesLeader(t *testing.T) {
	t.Parallel()

	n := newNodeState(1, nil, 0)
	tickUntil(n)
	if n.role.kind() != RoleLeader {
		t.Fatalf("role=%s, want leader", n.role.kind())
	}
}

func TestRequestVote(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		setup   func(n *nodeState)
		req     RequestVote
		granted bool
	}{
		{"grant", func(*nodeState) {}, RequestVote{Term: 1}, true},
		{
			"stale term", func(n *nodeState) { n.persistent.currentTerm = 2 },
			RequestVote{Term: 1},
			false,
		},
		{
			"already voted",
			func(n *nodeState) { n.persistent.currentTerm, n.persistent.votedFor = 1, 3 },
			RequestVote{Term: 1},
			false,
		},
		{
			"same candidate",
			func(n *nodeState) { n.persistent.currentTerm, n.persistent.votedFor = 1, 2 },
			RequestVote{Term: 1},
			true,
		},
		{
			"log behind", func(n *nodeState) { n.persistent.log = []Entry{{Term: 1, Index: 1}} },
			RequestVote{Term: 2},
			false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			n := newNodeState(1, []NodeID{2, 3}, 0)
			tt.setup(n)
			out := n.step(recv(2, &tt.req))

			resp := out[len(out)-1].(*Send).Message.(*RequestVoteResponse)
			if resp.VoteGranted != tt.granted {
				t.Fatalf("granted=%v, want %v", resp.VoteGranted, tt.granted)
			}
		})
	}
}

// cluster is a 3-node simulation with instant delivery. Isolated nodes neither send nor
// receive.
type cluster struct {
	nodes    map[NodeID]*nodeState
	isolated map[NodeID]bool
	ids      []NodeID
}

func newCluster(seed uint64) *cluster {
	c := &cluster{
		ids:      []NodeID{1, 2, 3},
		nodes:    map[NodeID]*nodeState{},
		isolated: map[NodeID]bool{},
	}
	for _, id := range c.ids {
		var peers []NodeID
		for _, p := range c.ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		c.nodes[id] = newNodeState(id, peers, seed)
	}
	return c
}

// tick advances every node by one tick and delivers all resulting messages.
func (c *cluster) tick() {
	var queue []Envelope
	for _, id := range c.ids {
		queue = append(queue, c.deliverable(c.nodes[id].step(&Tick{}))...)
	}
	for len(queue) > 0 {
		env := queue[0]
		queue = append(queue[1:], c.deliverable(c.nodes[env.To].step(&Receive{env}))...)
	}
}

func (c *cluster) deliverable(out []Output) []Envelope {
	var es []Envelope
	for _, env := range sends(out) {
		if !c.isolated[env.From] && !c.isolated[env.To] {
			es = append(es, env)
		}
	}
	return es
}

// leader returns the unique non-isolated leader, or None.
func (c *cluster) leader(t *testing.T) NodeID {
	t.Helper()
	lead := None
	for _, id := range c.ids {
		if c.nodes[id].role.kind() == RoleLeader && !c.isolated[id] {
			if lead != None {
				t.Fatalf("two leaders: %d and %d", lead, id)
			}
			lead = id
		}
	}
	return lead
}

func (c *cluster) runUntilLeader(t *testing.T) NodeID {
	t.Helper()
	for range 100 {
		c.tick()
		if l := c.leader(t); l != None {
			return l
		}
	}
	t.Fatal("no leader elected")
	return None
}

// TestElection checks Election Safety (at most one leader per term) over many seeds.
func TestElection(t *testing.T) {
	t.Parallel()

	for seed := range uint64(50) {
		c := newCluster(seed)
		leaders := map[Term]NodeID{}
		for range 100 {
			c.tick()
			for _, id := range c.ids {
				n := c.nodes[id]
				if n.role.kind() != RoleLeader {
					continue
				}
				if l, ok := leaders[n.persistent.currentTerm]; ok && l != id {
					t.Fatalf("seed %d: two leaders in term %d", seed, n.persistent.currentTerm)
				}
				leaders[n.persistent.currentTerm] = id
			}
		}
		if len(leaders) == 0 {
			t.Fatalf("seed %d: no leader elected", seed)
		}
	}
}

// TestPreVoteIsolatedNodeDoesNotDisrupt: a partitioned follower keeps its term (pre-votes
// fail) and, once back, does not depose the leader.
func TestPreVoteIsolatedNodeDoesNotDisrupt(t *testing.T) {
	t.Parallel()

	c := newCluster(0)
	lead := c.runUntilLeader(t)
	term := c.nodes[lead].persistent.currentTerm

	var follower NodeID
	for _, id := range c.ids {
		if id != lead {
			follower = id
			break
		}
	}
	c.isolated[follower] = true
	for range 10 * ElectionTicks {
		c.tick()
	}
	if got := c.nodes[follower].persistent.currentTerm; got != term {
		t.Fatalf("isolated node bumped its term: %d -> %d", term, got)
	}

	delete(c.isolated, follower)
	for range 10 * ElectionTicks {
		c.tick()
	}
	if got := c.leader(t); got != lead || c.nodes[lead].persistent.currentTerm != term {
		t.Fatalf("leader disrupted: was %d@%d, now %d@%d",
			lead, term, got, c.nodes[got].persistent.currentTerm)
	}
}

// TestPreVoteLeaderFailure: when the leader is gone, the others still elect a new one.
func TestPreVoteLeaderFailure(t *testing.T) {
	t.Parallel()

	c := newCluster(0)
	old := c.runUntilLeader(t)
	term := c.nodes[old].persistent.currentTerm

	c.isolated[old] = true
	lead := c.runUntilLeader(t)
	if lead == old || c.nodes[lead].persistent.currentTerm <= term {
		t.Fatalf("new leader %d@%d, old %d@%d",
			lead, c.nodes[lead].persistent.currentTerm, old, term)
	}
}

func sends(out []Output) []Envelope {
	var es []Envelope
	for _, o := range out {
		if s, ok := o.(*Send); ok {
			es = append(es, s.Envelope)
		}
	}
	return es
}
