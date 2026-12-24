package test_test

import (
	"log"
	"math/rand/v2"
	"testing"

	"github.com/margynn/graft/core"
	"github.com/margynn/graft/core/test/harness"
)

// seeds always run with `go test`, as fuzz corpus. Add here every seed that once failed,
// so it stays a regression test. Fuzzing (see README) explores other seeds.
var seeds = []uint64{
	// Defaults
	0x42,
	0xCAFE_BABE,
	0xDEAD_BEEF,
	0xBAD_C0DE,
	0xC0FFEE,
	0xFACE_FEED,
	0xFEED_FACE,
	0xBAAD_F00D,
	0x8BAD_F00D,
	0xDEAD_C0DE,
	0xABAD_1DEA,
	0xBADC_0FFE,
	0xFEE1_DEAD,
	0x600D_F00D,
	0xCAFED00D,
	0x1234_5678,
	0x8765_4321,
	0x0BAD_F00D,
	0xA5A5_A5A5,
	0x5A5A_5A5A,

	// Fuzz targets
	195948780,
}

func chance(rng *rand.Rand, percent int) bool {
	return percent > 0 && rng.IntN(100) < percent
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

		for tick := range 30 * core.ElectionTicks {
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

			if chance(rng, 50) { // 50% chance to propose data
				if _, err := c.Propose(from); err != nil {
					t.Fatalf("seed=%d tick=%d: %v", seed, tick, err)
				}
			}

			if chance(rng, 10) { // 10% chance to transfer leader {
				if err := c.Transfer(from, to); err != nil {
					t.Fatalf("seed=%d tick=%d: %v", seed, tick, err)
				}
			}
		}

		var term core.Term
		for _, id := range ids {
			term = max(term, c.Term(id))
		}

		t.Logf("seed=%d committed=%d term=%d installs=%d",
			seed,
			c.CommittedCount(),
			term,
			c.Installs(),
		)
	})
}
