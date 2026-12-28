# Graft

Sans-I/O [Raft](RAFT_PAPER.pdf) consensus in Go.

## Packages

- **`core/`** — pure, synchronous Raft state machine (`Node.Step(Input) []Output`). No I/O, no clock, no goroutines. Deterministic simulation tests live in `core/test/`.
- **`driver/`** — runtime that drives a `core.Node`: ticks, batched journal persistence (`Storage`, built-in `NewFSStorage`), per-peer `Transport`, and ordered `StateMachine` application. See [`driver/README.md`](driver/README.md).
- **`example/`** — runnable in-process KV cluster with snapshots and an interactive REPL (`example/repl/`). See [`example/README.md`](example/README.md).

## Features

- Leader election with **PreVote** and **CheckQuorum**
- Log replication with **fast backtracking** (`ConflictTerm`/`ConflictIndex`) and bounded messages
- Linearizable reads via **ReadIndex**
- **Snapshots & log compaction**
- Single-server **membership changes** with **non-voting learners** (auto-promoted once caught up)
- **Leadership transfer** (`TimeoutNow`)

## How it works

1. `core.Node` takes `Input`s (`Tick`, `Receive`, `Propose`, `ReadIndex`, `AddMember`, `RemoveMember`, `TransferLeadership`, `Snapshotted`, `Restored`) and returns ordered `Output`s (`Persist`, `Send`, `Commit`, `Result`, `Snapshot`, `Restore`).
2. `driver.D` owns the `core.Node` in a single event loop: it batches queued inputs, writes one durable `Persist` to `Storage` before any `Send` or `Commit`, and hands commits to a dedicated applier goroutine.
3. Applications implement `Transport` and `StateMachine` (plus optional `Snapshotter`), and use `driver.NewFSStorage` or a custom `Storage`.

## How to use

```go
store, _ := driver.NewFSStorage("./data/node-1")
d, _ := driver.New(1, store, transport, fsm, driver.WithBootstrap())
defer d.Stop()

// Write (replicated & applied)
p, _ := d.Propose(ctx, []byte("hello=world"))
_, _ = p.Wait(ctx)

// Linearizable read
if err := d.ReadIndex(ctx); err == nil {
    val, _ := fsm.Get("hello")
}
```

Run the interactive KV example:

```bash
go run ./example -dir ./data
```

## Development

```bash
make test    # go test -race ./...
make lint    # go mod tidy, go vet, golangci-lint
make cover   # coverage report for core
make fuzz    # fuzz tests (FUZZTIME=30s)
make all     # clean, fmt, lint, test, build
```
