package cluster_test

import (
	"testing"

	"github.com/margynn/graft"
	cluster "github.com/margynn/graft/clustertest"
)

func newCluster(t *testing.T, n int, opts ...cluster.Option) *cluster.C {
	t.Helper()
	c, err := cluster.New(n, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// leader returns the unique leader, or None. Fails on two leaders.
func getLeader(t *testing.T, c *cluster.C) graft.NodeID {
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

// followers return the slice of all (including isolated and crashed) followers.
func getFollowers(t *testing.T, c *cluster.C) []graft.NodeID {
	t.Helper()
	followers := []graft.NodeID{}
	for _, id := range c.IDs() {
		if c.Node(id).Role() == graft.RoleFollower {
			followers = append(followers, id)
		}
	}
	return followers
}

// transferLeadership to given to Node.
func transferLeadership(t *testing.T, c *cluster.C, to graft.NodeID) graft.NodeID {
	t.Helper()
	old := getLeader(t, c)
	term := c.Term(old)
	if err := c.Transfer(old, to); err != nil {
		t.Fatal(err)
	}
	lead := runUntilLeader(t, c)
	if lead != to || c.Term(lead) <= term {
		t.Fatalf("transfer to %d failed: leader %d@%d", to, lead, c.Term(lead))
	}
	return lead
}

func runUntilLeader(t *testing.T, c *cluster.C) graft.NodeID {
	t.Helper()
	for range 100 {
		if err := c.Tick(); err != nil {
			t.Fatal(err)
		}
		if l := getLeader(t, c); l != graft.None {
			return l
		}
	}
	t.Fatal("no leader elected")
	return graft.None
}

// TestFollowersKnowLeader: once elected, every follower records the leader.
func TestFollowersKnowLeader(t *testing.T) {
	t.Parallel()

	c := newCluster(t, 10)
	lead := runUntilLeader(t, c)
	if err := c.Tick(); err != nil {
		t.Fatal(err)
	}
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

	c := newCluster(t, 10)
	lead := runUntilLeader(t, c)
	term := c.Term(lead)

	follower := c.IDs()[0]
	if follower == lead {
		follower = c.IDs()[1]
	}
	c.Isolate(follower)
	if err := c.Ticks(10 * graft.ElectionTicks); err != nil {
		t.Fatal(err)
	}
	if got := c.Term(follower); got != term {
		t.Fatalf("isolated node bumped its term: %d -> %d", term, got)
	}

	c.Heal(follower)
	if err := c.Ticks(10 * graft.ElectionTicks); err != nil {
		t.Fatal(err)
	}
	if got := getLeader(t, c); got != lead || c.Term(lead) != term {
		t.Fatalf("leader disrupted: was %d@%d, now %d", lead, term, got)
	}
}

// TestLeaderFailure: when the leader is gone, the others elect a new one in a later term.
func TestLeaderFailure(t *testing.T) {
	t.Parallel()

	c := newCluster(t, 10)
	old := runUntilLeader(t, c)
	term := c.Term(old)

	c.Isolate(old)
	lead := runUntilLeader(t, c)
	if lead == old || c.Term(lead) <= term {
		t.Fatalf("new leader %d@%d, old %d@%d", lead, c.Term(lead), old, term)
	}
}

// TestCheckQuorumIsolatedLeaderStepsDown: a leader cut off from the majority steps down
// by itself instead of believing it is leader forever.
func TestCheckQuorumIsolatedLeaderStepsDown(t *testing.T) {
	t.Parallel()

	c := newCluster(t, 10)
	lead := runUntilLeader(t, c)
	c.Isolate(lead)
	if err := c.Ticks(2 * graft.ElectionTicks); err != nil {
		t.Fatal(err)
	}
	if r := c.Node(lead).Role(); r == graft.RoleLeader {
		t.Fatalf("isolated leader %d still %s", lead, r)
	}
}

// TestLeaderStability: a healthy leader and cluster does not trigger a new term.
func TestLeaderStability(t *testing.T) {
	t.Parallel()
	c := newCluster(t, 100)

	lead := runUntilLeader(t, c)
	if len(getFollowers(t, c)) != 99 {
		t.Fatal("number of followers is invalid")
	}

	previousTerm := c.Term(lead)
	if err := c.Ticks(1000 * graft.ElectionTicks); err != nil {
		t.Fatal(err)
	}

	term := c.Term(lead)
	if previousTerm != term {
		t.Fatalf("term changed %d != %d", previousTerm, term)
	}
}

// TestClusterMinority: 2 of 5 nodes isolated (below quorum) for many election timeouts.
// PreVote keeps them from ever becoming leader or bumping their term (thesis §9.6), while
// the majority keeps its leader and can still elect a new one (leadership transfer).
func TestClusterMinority(t *testing.T) {
	t.Parallel()
	c := newCluster(t, 5)

	lead := runUntilLeader(t, c)
	term := c.Term(lead)
	fls := getFollowers(t, c)
	minority := fls[:2]
	for _, id := range minority {
		c.Isolate(id)
	}

	for range 10 * graft.ElectionTicks {
		if err := c.Tick(); err != nil {
			t.Fatal(err)
		}
		for _, id := range minority {
			if c.Node(id).Role() == graft.RoleLeader {
				t.Fatalf("isolated node %d became leader", id)
			}
		}
		if got := getLeader(t, c); got != lead {
			t.Fatalf("majority lost its leader: %d, want %d", got, lead)
		}
	}

	for _, id := range minority {
		if got := c.Term(id); got != term {
			t.Fatalf("isolated node %d: term %d, want %d", id, got, term)
		}
	}

	// The majority can still elect: transfer leadership within it.
	newLead := transferLeadership(t, c, fls[2])
	for _, id := range minority {
		if c.Term(id) >= c.Term(newLead) {
			t.Fatalf("isolated node %d caught up the majority term", id)
		}
	}
}

/* Additional tests


- Leader dans la minorité (split brain) : partition 3 + 2, avec le leader côté 2.
    - La majorité élit un nouveau leader, à un term supérieur.
    - L'ancien abdique (CheckQuorum).
    - Après Heal, il suit le nouveau leader et adopte son term.
- No-op commitée : après l'élection, tous les nœuds commitent l'index 1. Il faut un accesseur c.Commit(id).
*/
