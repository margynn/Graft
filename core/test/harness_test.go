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
}

// FuzzHarness fuzzes the cluster and verifies all invariants.
func FuzzHarness(f *testing.F) {
	for _, seed := range seeds {
		f.Add(seed)
	}

	const maxNodes = 10

	f.Fuzz(func(t *testing.T, seed uint64) {
		rng := rand.New(rand.NewPCG(seed, 1))

		c, err := harness.New(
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

		nextId := 1

		for tick := range 30 * core.ElectionTicks {
			ids := c.IDs()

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

			// 50% chance to propose data
			if c.Chance(50) {
				if _, err := c.Propose(from); err != nil {
					t.Fatalf("seed=%d tick=%d: %v", seed, tick, err)
				}
			}

			// 10% chance to transfer leader
			if c.Chance(10) {
				if err := c.Transfer(from, to); err != nil {
					t.Fatalf("seed=%d tick=%d: %v", seed, tick, err)
				}
			}

			// 15% chance to add a new member
			if c.Chance(15) && len(ids) <= maxNodes {
				nextId += 1
				if _, err := c.AddMember(core.NodeID(nextId)); err != nil {
					t.Fatalf("seed=%d tick=%d: %v", seed, tick, err)
				}
			}

			// 10% chance to remove a member
			if c.Chance(10) {
				id := ids[rng.IntN(len(ids))]
				if _, err := c.RemoveMember(core.NodeID(id)); err != nil {
					t.Fatalf("seed=%d tick=%d: %v", seed, tick, err)
				}
			}
		}

		var term core.Term
		for _, id := range c.IDs() {
			term = max(term, c.Term(id))
		}

		t.Logf("seed=%d nodes=%d committed=%d term=%d installs=%d",
			seed,
			len(c.IDs()),
			c.CommittedCount(),
			term,
			c.Installs(),
		)
	})
}
