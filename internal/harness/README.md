# harness

Deterministic simulation of a graft cluster, driven only through graft's public API.
Every `Step` output is checked against Raft invariants where it happens.

## Use

```go
c, err := harness.New(3,
	harness.WithSeed(seed),
	harness.WithChaos(harness.ChaosConfig{Drop: 10, Delay: 20, Crash: 1, Restart: 10}),
)
if err := c.Ticks(100); err != nil { // first invariant violation
	t.Fatal(err)
}
```
