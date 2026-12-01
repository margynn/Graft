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
func leader(t *testing.T, c *cluster.C) graft.NodeID {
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

func runUntilLeader(t *testing.T, c *cluster.C) graft.NodeID {
	t.Helper()
	for range 100 {
		if err := c.Tick(); err != nil {
			t.Fatal(err)
		}
		if l := leader(t, c); l != graft.None {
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
	if got := leader(t, c); got != lead || c.Term(lead) != term {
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

/* Additional tests

quatre scénarios sur réseau parfait :

- Stabilité : u
	n leader en bonne santé reste leader. Le term ne bouge pas pendant 10 * ElectionTicks.
- Minorité :
	avec 5 nœuds, on isole 2 nœuds.
	Ils ne deviennent jamais leader et leur term ne bouge pas (PreVote).
	La majorité garde son leader.
- Leader dans la minorité (split brain) : partition 3 + 2, avec le leader côté 2.
    - La majorité élit un nouveau leader, à un term supérieur.
    - L'ancien abdique (CheckQuorum).
    - Après Heal, il suit le nouveau leader et adopte son term.
- No-op commitée : après l'élection, tous les nœuds commitent l'index 1. Il faut un accesseur c.Commit(id).
*/
