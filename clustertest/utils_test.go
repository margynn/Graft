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
		c.Tick()
		if l := leader(t, c); l != graft.None {
			return l
		}
	}
	t.Fatal("no leader elected")
	return graft.None
}
