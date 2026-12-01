package cluster_test

import (
	"testing"

	"github.com/margynn/graft"
	cluster "github.com/margynn/graft/clustertest"
)

// seeds always run with `go test`, as fuzz corpus. Add here every seed that once failed,
// so it stays a regression test. Fuzzing (see README) explores other seeds.
var seeds = []uint64{
	42,
}

// FuzzElectionSafety: at most one leader per term (Figure 3), over a chaotic network.
// Liveness is not checked: chaos may prevent any election.
func FuzzElectionSafety(f *testing.F) {
	for _, seed := range seeds {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, seed uint64) {
		t.Logf("seed=%d", seed) // shown on failure and with -v; replay with the README command
		c := newCluster(t, 9, cluster.WithSeed(seed), cluster.WithChaos())
		leaders := map[graft.Term]graft.NodeID{}
		for range 100 {
			c.Tick()
			// Every node, isolated ones included: a stale leader still counts.
			for _, id := range c.IDs() {
				n := c.Node(id)
				if n.Role() != graft.RoleLeader {
					continue
				}
				if l, ok := leaders[n.Term()]; ok && l != id {
					t.Fatalf("seed=%d: two leaders in term %d: %d and %d", seed, n.Term(), l, id)
				}
				leaders[n.Term()] = id
			}
		}
	})
}
