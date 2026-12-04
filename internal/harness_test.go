package internal

import (
	"log"
	"math/rand/v2"
	"testing"

	"github.com/margynn/graft"
	"github.com/margynn/graft/internal/harness"
)

// seeds always run with `go test`, as fuzz corpus. Add here every seed that once failed,
// so it stays a regression test. Fuzzing (see README) explores other seeds.
var seeds = []uint64{
	42,
}

// FuzzHarness fuzzes the cluster and verifies all invariants.
func FuzzHarness(f *testing.F) {
	for _, seed := range seeds {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, seed uint64) {
		rng := rand.New(rand.NewPCG(seed, 1))

		c, err := harness.New(
			5,
			harness.WithSeed(seed),
			harness.WithChaos(harness.ChaosConfig{
				Drop:      20,
				Duplicate: 10,
				Shuffle:   80,
				Delay:     40,
				Crash:     5,
				Restart:   50,
			}))
		if err != nil {
			log.Fatal(err)
		}

		ids := c.IDs()

		for tick := range 10 * graft.ElectionTicks {
			if err := c.Tick(); err != nil {
				t.Fatalf("seed=%d tick=%d: %v", seed, tick, err)
			}

			// Prefer a leader to keep the log growing; otherwise, target a random node.
			targets := c.Leaders()
			if len(targets) == 0 {
				targets = ids
			}
			from := targets[rng.IntN(len(targets))]
			to := ids[rng.IntN(len(ids))]

			if _, err := c.Propose(from); err != nil {
				t.Fatalf("seed=%d tick=%d: %v", seed, tick, err)
			}

			if err := c.Transfer(from, to); err != nil {
				t.Fatalf("seed=%d tick=%d: %v", seed, tick, err)
			}
		}

		var term graft.Term
		for _, id := range ids {
			term = max(term, c.Term(id))
		}

		t.Logf("seed=%d committed=%d term=%d", seed, c.CommittedCount(), term)
	})
}
