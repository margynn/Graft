package cluster_test

import (
	"math/rand/v2"
	"testing"

	cluster "github.com/margynn/graft/clustertest"
)

// seeds always run with `go test`, as fuzz corpus. Add here every seed that once failed,
// so it stays a regression test. Fuzzing (see README) explores other seeds.
var seeds = []uint64{
	42,
}

// FuzzInvariants: fuzz the cluster and verify every invariants.go hold.
func FuzzInvariants(f *testing.F) {
	for _, seed := range seeds { // hydrate existing seeds
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, seed uint64) {
		t.Logf("seed=%d", seed) // shown on failure and with -v; replay with the README command

		c := newCluster(t, 20, cluster.WithSeed(seed), cluster.WithChaos())
		rng := rand.New(rand.NewPCG(seed, 1))
		for tick := range 100 {
			if err := c.Tick(); err != nil {
				t.Fatalf("seed=%d tick=%d: %v", seed, tick, err)
			}
			// One proposal per tick: to a leader if any, so the log grows; otherwise to a
			// random node, which rejects it.
			id := c.IDs()[rng.IntN(len(c.IDs()))]
			if ls := c.Leaders(); len(ls) > 0 {
				id = ls[rng.IntN(len(ls))]
			}
			if _, err := c.Propose(id); err != nil {
				t.Fatalf("seed=%d tick=%d: %v", seed, tick, err)
			}
		}
	})
}
