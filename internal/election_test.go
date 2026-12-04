package cluster_test

// import (
// 	"testing"

// 	"github.com/margynn/graft"
// 	cluster "github.com/margynn/graft/sim/internal"
// )

// func newCluster(t *testing.T, n int, opts ...cluster.Option) *cluster.C {
// 	t.Helper()
// 	c, err := cluster.New(n, opts...)
// 	if err != nil {
// 		t.Fatal(err)
// 	}
// 	return c
// }

// // leader returns the unique leader, or None. Fails on two leaders.
// func getLeader(t *testing.T, c *cluster.C) graft.NodeID {
// 	t.Helper()
// 	ls := c.Leaders()
// 	if len(ls) > 1 {
// 		t.Fatalf("two leaders: %v", ls)
// 	}
// 	if len(ls) == 0 {
// 		return graft.None
// 	}
// 	return ls[0]
// }

// // followers return the slice of all (including isolated and crashed) followers.
// func getFollowers(t *testing.T, c *cluster.C) []graft.NodeID {
// 	t.Helper()
// 	followers := []graft.NodeID{}
// 	for _, id := range c.IDs() {
// 		if c.Node(id).Role() == graft.RoleFollower {
// 			followers = append(followers, id)
// 		}
// 	}
// 	return followers
// }

// // transferLeadership to given to Node.
// func transferLeadership(t *testing.T, c *cluster.C, to graft.NodeID) graft.NodeID {
// 	t.Helper()
// 	old := getLeader(t, c)
// 	term := c.Term(old)
// 	if err := c.Transfer(old, to); err != nil {
// 		t.Fatal(err)
// 	}
// 	lead := runUntilLeader(t, c)
// 	if lead != to || c.Term(lead) <= term {
// 		t.Fatalf("transfer to %d failed: leader %d@%d", to, lead, c.Term(lead))
// 	}
// 	return lead
// }

// func runUntilLeader(t *testing.T, c *cluster.C) graft.NodeID {
// 	t.Helper()
// 	for range 100 {
// 		if err := c.Tick(); err != nil {
// 			t.Fatal(err)
// 		}
// 		if l := getLeader(t, c); l != graft.None {
// 			return l
// 		}
// 	}
// 	t.Fatal("no leader elected")
// 	return graft.None
// }

// // TestFollowersKnowLeader: once elected, every follower records the leader.
// func TestFollowersKnowLeader(t *testing.T) {
// 	t.Parallel()

// 	c := newCluster(t, 10)
// 	lead := runUntilLeader(t, c)
// 	if err := c.Tick(); err != nil {
// 		t.Fatal(err)
// 	}
// 	for _, id := range c.IDs() {
// 		if got := c.Node(id).Leader(); got != lead {
// 			t.Fatalf("node %d: leader=%d, want %d", id, got, lead)
// 		}
// 	}
// }

// // TestPreVoteIsolatedNodeDoesNotDisrupt: a partitioned follower keeps its term (pre-votes
// // fail) and, once back, does not depose the leader.
// func TestPreVoteIsolatedNodeDoesNotDisrupt(t *testing.T) {
// 	t.Parallel()

// 	c := newCluster(t, 10)
// 	lead := runUntilLeader(t, c)
// 	term := c.Term(lead)

// 	follower := c.IDs()[0]
// 	if follower == lead {
// 		follower = c.IDs()[1]
// 	}
// 	c.Isolate(follower)
// 	if err := c.Ticks(10 * graft.ElectionTicks); err != nil {
// 		t.Fatal(err)
// 	}
// 	if got := c.Term(follower); got != term {
// 		t.Fatalf("isolated node bumped its term: %d -> %d", term, got)
// 	}

// 	c.Heal(follower)
// 	if err := c.Ticks(10 * graft.ElectionTicks); err != nil {
// 		t.Fatal(err)
// 	}
// 	if got := getLeader(t, c); got != lead || c.Term(lead) != term {
// 		t.Fatalf("leader disrupted: was %d@%d, now %d", lead, term, got)
// 	}
// }

// // TestLeaderFailure: when the leader is gone, the others elect a new one in a later term.
// func TestLeaderFailure(t *testing.T) {
// 	t.Parallel()

// 	c := newCluster(t, 10)
// 	old := runUntilLeader(t, c)
// 	term := c.Term(old)

// 	c.Isolate(old)
// 	lead := runUntilLeader(t, c)
// 	if lead == old || c.Term(lead) <= term {
// 		t.Fatalf("new leader %d@%d, old %d@%d", lead, c.Term(lead), old, term)
// 	}
// }

// // TestCheckQuorumIsolatedLeaderStepsDown: a leader cut off from the majority steps down
// // by itself instead of believing it is leader forever.
// func TestCheckQuorumIsolatedLeaderStepsDown(t *testing.T) {
// 	t.Parallel()

// 	c := newCluster(t, 10)
// 	lead := runUntilLeader(t, c)
// 	c.Isolate(lead)
// 	if err := c.Ticks(2 * graft.ElectionTicks); err != nil {
// 		t.Fatal(err)
// 	}
// 	if r := c.Node(lead).Role(); r == graft.RoleLeader {
// 		t.Fatalf("isolated leader %d still %s", lead, r)
// 	}
// 	newLead := runUntilLeader(t, c)
// 	c.Heal(lead)
// 	if err := c.Tick(); err != nil {
// 		t.Fatal(err)
// 	}
// 	if l := c.Node(lead).Leader(); l != newLead {
// 		t.Fatalf("healder node did not catch up")
// 	}
// }

// // TestLeaderStability: a healthy leader and cluster does not trigger a new term.
// func TestLeaderStability(t *testing.T) {
// 	t.Parallel()
// 	c := newCluster(t, 100)

// 	lead := runUntilLeader(t, c)
// 	if len(getFollowers(t, c)) != 99 {
// 		t.Fatal("number of followers is invalid")
// 	}

// 	previousTerm := c.Term(lead)
// 	if err := c.Ticks(1000 * graft.ElectionTicks); err != nil {
// 		t.Fatal(err)
// 	}

// 	term := c.Term(lead)
// 	if previousTerm != term {
// 		t.Fatalf("term changed %d != %d", previousTerm, term)
// 	}
// }

// // TestClusterMinority: 2 of 5 nodes isolated (below quorum) for many election timeouts.
// // PreVote keeps them from ever becoming leader or bumping their term (thesis §9.6), while
// // the majority keeps its leader and can still elect a new one (leadership transfer).
// func TestClusterMinority(t *testing.T) {
// 	t.Parallel()
// 	c := newCluster(t, 5)

// 	lead := runUntilLeader(t, c)
// 	term := c.Term(lead)
// 	fls := getFollowers(t, c)
// 	minority := fls[:2]
// 	for _, id := range minority {
// 		c.Isolate(id)
// 	}

// 	for range 10 * graft.ElectionTicks {
// 		if err := c.Tick(); err != nil {
// 			t.Fatal(err)
// 		}
// 		for _, id := range minority {
// 			if c.Node(id).Role() == graft.RoleLeader {
// 				t.Fatalf("isolated node %d became leader", id)
// 			}
// 		}
// 		if got := getLeader(t, c); got != lead {
// 			t.Fatalf("majority lost its leader: %d, want %d", got, lead)
// 		}
// 	}

// 	for _, id := range minority {
// 		if got := c.Term(id); got != term {
// 			t.Fatalf("isolated node %d: term %d, want %d", id, got, term)
// 		}
// 	}

// 	// The majority can still elect: transfer leadership within it.
// 	newLead := transferLeadership(t, c, fls[2])
// 	for _, id := range minority {
// 		if c.Term(id) >= c.Term(newLead) {
// 			t.Fatalf("isolated node %d caught up the majority term", id)
// 		}
// 	}
// }

// // TestTransferFailure: a transfer to an isolated node cannot complete. The leader keeps
// // its leadership and term, rejects proposals while the transfer is pending, then aborts
// // after ElectionTicks (thesis §3.10) and accepts and commits proposals again.
// func TestTransferFailure(t *testing.T) {
// 	t.Parallel()
// 	c := newCluster(t, 5)

// 	lead := runUntilLeader(t, c)
// 	term := c.Term(lead)
// 	minority := getFollowers(t, c)[:2]
// 	for _, id := range minority {
// 		c.Isolate(id)
// 	}

// 	if err := c.Transfer(lead, minority[0]); err != nil {
// 		t.Fatal(err)
// 	}
// 	res, err := c.Propose(lead)
// 	if err != nil {
// 		t.Fatal(err)
// 	}
// 	if res.Accepted {
// 		t.Fatalf("proposal during transfer: %+v, want rejected", res)
// 	}

// 	for range graft.ElectionTicks {
// 		if err := c.Tick(); err != nil {
// 			t.Fatal(err)
// 		}
// 		if got := getLeader(t, c); got != lead || c.Term(lead) != term {
// 			t.Fatalf("leader changed: %d@%d, want %d@%d", got, c.Term(got), lead, term)
// 		}
// 	}

// 	committed := c.Committed()
// 	res, err = c.Propose(lead)
// 	if err != nil {
// 		t.Fatal(err)
// 	}
// 	if !res.Accepted {
// 		t.Fatalf("proposal after abort: %+v, want accepted", res)
// 	}
// 	if err := c.Ticks(2); err != nil {
// 		t.Fatal(err)
// 	}
// 	if c.Committed() <= committed {
// 		t.Fatal("proposal after abort not committed")
// 	}
// }

// // TestNoOpCommitted: a new leader commits its no-op (index 1) on every node, without any
// // proposal (§5.4.2, thesis §6.4).
// func TestNoOpCommitted(t *testing.T) {
// 	t.Parallel()
// 	c := newCluster(t, 5)

// 	runUntilLeader(t, c)
// 	if err := c.Ticks(2); err != nil {
// 		t.Fatal(err)
// 	}
// 	for _, id := range c.IDs() {
// 		if got := c.Commit(id); got != 1 {
// 			t.Fatalf("node %d: commit=%d, want 1", id, got)
// 		}
// 	}
// }

// // lagBehind isolates id while the leader commits n entries, so id falls behind.
// func lagBehind(t *testing.T, c *cluster.C, lead, id graft.NodeID, n int) {
// 	t.Helper()
// 	c.Isolate(id)
// 	for range n {
// 		if res, err := c.Propose(lead); err != nil || !res.Accepted {
// 			t.Fatalf("propose: %+v, %v", res, err)
// 		}
// 	}
// 	if err := c.Tick(); err != nil {
// 		t.Fatal(err)
// 	}
// 	if c.Commit(id) >= c.Commit(lead) {
// 		t.Fatalf("node %d not lagging: commit=%d, leader=%d", id, c.Commit(id), c.Commit(lead))
// 	}
// }

// // TestTransferToLaggingNodeCatchesUp: the leader first replicates the missing entries,
// // then sends TimeoutNow; the transferee wins with an up-to-date log (thesis §3.10).
// func TestTransferToLaggingNodeCatchesUp(t *testing.T) {
// 	t.Parallel()
// 	c := newCluster(t, 5)

// 	old := runUntilLeader(t, c)
// 	term := c.Term(old)
// 	to := getFollowers(t, c)[0]
// 	lagBehind(t, c, old, to, 3)

// 	c.Heal(to)
// 	if err := c.Transfer(old, to); err != nil {
// 		t.Fatal(err)
// 	}
// 	for range graft.ElectionTicks {
// 		if err := c.Tick(); err != nil {
// 			t.Fatal(err)
// 		}
// 		if getLeader(t, c) == to {
// 			break
// 		}
// 	}
// 	if got := getLeader(t, c); got != to || c.Term(to) <= term {
// 		t.Fatalf("leader %d@%d, want %d after %d", got, c.Term(got), to, term)
// 	}
// }

// // TestTransferToLaggingNodeFails: a transferee that cannot catch up never gets
// // TimeoutNow; the leader aborts after ElectionTicks and keeps its leadership and term.
// // Once back, the node catches up as a plain follower.
// func TestTransferToLaggingNodeFails(t *testing.T) {
// 	t.Parallel()
// 	c := newCluster(t, 5)

// 	lead := runUntilLeader(t, c)
// 	term := c.Term(lead)
// 	to := getFollowers(t, c)[0]
// 	lagBehind(t, c, lead, to, 3)

// 	if err := c.Transfer(lead, to); err != nil {
// 		t.Fatal(err)
// 	}
// 	if err := c.Ticks(graft.ElectionTicks); err != nil {
// 		t.Fatal(err)
// 	}
// 	if res, err := c.Propose(lead); err != nil || !res.Accepted {
// 		t.Fatalf("transfer not aborted: %+v, %v", res, err)
// 	}

// 	c.Heal(to)
// 	if err := c.Ticks(2); err != nil {
// 		t.Fatal(err)
// 	}
// 	if got := getLeader(t, c); got != lead || c.Term(lead) != term || c.Term(to) != term {
// 		t.Fatalf("leader %d@%d (node %d@%d), want %d@%d",
// 			got, c.Term(got), to, c.Term(to), lead, term)
// 	}
// 	if c.Commit(to) != c.Commit(lead) {
// 		t.Fatalf("node %d: commit=%d, want %d", to, c.Commit(to), c.Commit(lead))
// 	}
// }
