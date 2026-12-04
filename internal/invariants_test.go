package cluster_test

// import (
// 	"math/rand/v2"
// 	"testing"

// 	"github.com/margynn/graft"
// 	cluster "github.com/margynn/graft/sim/internal"
// )

// // seeds always run with `go test`, as fuzz corpus. Add here every seed that once failed,
// // so it stays a regression test. Fuzzing (see README) explores other seeds.
// var seeds = []uint64{}

// // FuzzInvariants fuzzes the cluster and verifies all invariants.
// func FuzzInvariants(f *testing.F) {
// 	for seed := range 100 {
// 		f.Add(uint64(seed))
// 	}
// 	for _, seed := range seeds {
// 		f.Add(seed)
// 	}

// 	f.Fuzz(func(t *testing.T, seed uint64) {
// 		c := newCluster(t, 20, cluster.WithSeed(seed), cluster.WithChaos())
// 		rng := rand.New(rand.NewPCG(seed, 1))
// 		ids := c.IDs()

// 		for tick := range 10 * graft.ElectionTicks {
// 			if err := c.Tick(); err != nil {
// 				t.Fatalf("seed=%d tick=%d: %v", seed, tick, err)
// 			}

// 			// Prefer a leader to keep the log growing; otherwise, target a random node.
// 			targets := c.Leaders()
// 			if len(targets) == 0 {
// 				targets = ids
// 			}

// 			id := targets[rng.IntN(len(targets))]
// 			if _, err := c.Propose(id); err != nil {
// 				t.Fatalf("seed=%d tick=%d: %v", seed, tick, err)
// 			}

// 			from := ids[rng.IntN(len(ids))]
// 			to := ids[rng.IntN(len(ids))]
// 			if err := c.Transfer(from, to); err != nil {
// 				t.Fatalf("seed=%d tick=%d: %v", seed, tick, err)
// 			}
// 		}

// 		var term graft.Term
// 		for _, id := range ids {
// 			term = max(term, c.Term(id))
// 		}

// 		t.Logf("seed=%d committed=%d term=%d", seed, c.Committed(), term)
// 	})
// }
