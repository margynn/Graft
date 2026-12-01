# clustertest

Black-box simulation harness for graft, using only its public API.
`C`: in-memory cluster, node isolation, seed-driven. Instant in-order delivery by default;
`WithChaos()` makes the network unreliable.

- Scenario tests (`*_test.go`, perfect network): precise, deterministic behaviors.
- Invariant tests (`invariant_test.go`, chaotic network): Raft safety properties, as Go fuzz
  tests over the seed. Same seed, same run.

## Run

```sh
go test ./clustertest
```

Runs scenarios, and every invariant test once per seed in `seeds` (`invariant_test.go`).
Deterministic: safe for CI.

## Find a failing seed

```sh
go test ./clustertest -run '^$' -fuzz FuzzElectionSafety -fuzztime 60s
```

- Generates seeds until one fails or `-fuzztime` expires. One `-fuzz` target per run.
- On failure, Go saves the input to `testdata/fuzz/FuzzElectionSafety/<hash>` and prints
  its path. The log shows `seed=<n>`.
- That file is replayed by every `go test` from then on. Commit it, or add the seed to
  `seeds` and delete the file.

## Replay a seed

```sh
go test ./clustertest -run 'FuzzElectionSafety/<hash>' -v
```

`-v` prints `seed=<n>` for every run, even passing ones.
