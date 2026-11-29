package rafttest

import (
	"testing"

	"github.com/margynn/graft"
)

func newCluster(t *testing.T, seed uint64) *Cluster {
	t.Helper()
	c, err := NewCluster(3, seed)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// leader returns the unique leader, or None. Fails on two leaders.
func leader(t *testing.T, c *Cluster) graft.NodeID {
	t.Helper()
	ls := c.Leaders()
	if len(ls) > 1 {
		t.Fatalf("two leaders: %v", ls)
	}
	if len(ls) == 0 {
		return graft.None
	}
	return ls[0]
}

func runUntilLeader(t *testing.T, c *Cluster) graft.NodeID {
	t.Helper()
	for range 100 {
		c.Tick()
		if l := leader(t, c); l != graft.None {
			return l
		}
	}
	t.Fatal("no leader elected")
	return graft.None
}

func runTicks(c *Cluster, n int) {
	for range n {
		c.Tick()
	}
}

// TestElectionSafety: at most one leader per term, and a leader is elected, over many seeds.
func TestElectionSafety(t *testing.T) {
	t.Parallel()

	for seed := range uint64(50) {
		c := newCluster(t, seed)
		leaders := map[graft.Term]graft.NodeID{}
		for range 100 {
			c.Tick()
			for _, id := range c.Leaders() {
				term := c.Node(id).Term()
				if l, ok := leaders[term]; ok && l != id {
					t.Fatalf("seed %d: two leaders in term %d", seed, term)
				}
				leaders[term] = id
			}
		}
		if len(leaders) == 0 {
			t.Fatalf("seed %d: no leader elected", seed)
		}
	}
}

// TestFollowersKnowLeader: once elected, every follower records the leader.
func TestFollowersKnowLeader(t *testing.T) {
	t.Parallel()

	c := newCluster(t, 0)
	lead := runUntilLeader(t, c)
	c.Tick()
	for _, id := range c.IDs() {
		if got := c.Node(id).Leader(); got != lead {
			t.Fatalf("node %d: leader=%d, want %d", id, got, lead)
		}
	}
}

// TestPreVoteIsolatedNodeDoesNotDisrupt: a partitioned follower keeps its term (pre-votes
// fail) and, once back, does not depose the leader.
func TestPreVoteIsolatedNodeDoesNotDisrupt(t *testing.T) {
	t.Parallel()

	c := newCluster(t, 0)
	lead := runUntilLeader(t, c)
	term := c.Node(lead).Term()

	follower := c.IDs()[0]
	if follower == lead {
		follower = c.IDs()[1]
	}
	c.Isolate(follower)
	runTicks(c, 10*graft.ElectionTicks)
	if got := c.Node(follower).Term(); got != term {
		t.Fatalf("isolated node bumped its term: %d -> %d", term, got)
	}

	c.Heal(follower)
	runTicks(c, 10*graft.ElectionTicks)
	if got := leader(t, c); got != lead || c.Node(lead).Term() != term {
		t.Fatalf("leader disrupted: was %d@%d, now %d", lead, term, got)
	}
}

// TestLeaderFailure: when the leader is gone, the others elect a new one in a later term.
func TestLeaderFailure(t *testing.T) {
	t.Parallel()

	c := newCluster(t, 0)
	old := runUntilLeader(t, c)
	term := c.Node(old).Term()

	c.Isolate(old)
	lead := runUntilLeader(t, c)
	if lead == old || c.Node(lead).Term() <= term {
		t.Fatalf("new leader %d@%d, old %d@%d", lead, c.Node(lead).Term(), old, term)
	}
}

// TestCheckQuorumIsolatedLeaderStepsDown: a leader cut off from the majority steps down
// by itself instead of believing it is leader forever.
func TestCheckQuorumIsolatedLeaderStepsDown(t *testing.T) {
	t.Parallel()

	c := newCluster(t, 0)
	lead := runUntilLeader(t, c)
	c.Isolate(lead)
	runTicks(c, 2*graft.ElectionTicks)
	if r := c.Node(lead).Role(); r == graft.RoleLeader {
		t.Fatalf("isolated leader %d still %s", lead, r)
	}
}
