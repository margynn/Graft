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

/* Missing invariants tests

1. Les 5 propriétés de la Figure 3 (le cœur)
- Leader Append-Only : un leader n'écrase ni ne supprime jamais d'entrée de son propre log. Tant qu'un nœud est leader d'un terme, chaque PersistEntries qu'il émet commence après son dernier index.
- Log Matching : si deux nœuds ont une entrée avec le même index et le même terme, leurs logs sont identiques jusqu'à cet index.
- Leader Completeness : quand un nœud devient leader, son log contient toutes les entrées déjà commitées, quel que soit le nœud qui les a commitées.
- State Machine Safety : deux nœuds ne commitent jamais deux entrées différentes au même index. On le vérifie avec une table globale index → entrée commitée.

2. Invariants par nœud (simples, attrapent beaucoup de bugs)
- Term monotone : Term() et le term de PersistState ne diminuent jamais.
- Un vote par terme : pour un même terme, VotedFor ne passe jamais d'un candidat à un autre. Il peut seulement passer de None à un candidat.
- Commit monotone : chaque Commit{Index} est plus grand que le précédent.
- Commit dans le log : on ne commite jamais au-delà de son log persisté.
- Commit durable : une fois Commit{i} émis, aucun PersistEntries ultérieur ne commence à un index ≤ i. Une entrée commitée ne change plus.

*/
