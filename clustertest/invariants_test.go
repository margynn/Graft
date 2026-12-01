package cluster_test

import (
	"math/rand/v2"
	"testing"

	"github.com/margynn/graft"
	cluster "github.com/margynn/graft/clustertest"
)

// seeds always run with `go test`, as fuzz corpus. Add here every seed that once failed,
// so it stays a regression test. Fuzzing (see README) explores other seeds.
var seeds = []uint64{
	42,
}

// FuzzInvariants: fuzz the cluster and verify every invariants.go hold.
func FuzzInvariants(f *testing.F) {
	for seed := range 100 { // hydrate static seeds
		f.Add(uint64(seed))
	}

	for _, seed := range seeds { // hydrate discovered seeds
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

		// Highest term reached: how many elections chaos provoked.
		var term graft.Term
		for _, id := range c.IDs() {
			term = max(term, c.Term(id))
		}
		t.Logf("seed=%d committed=%d term=%d", seed, c.Committed(), term)
	})
}
