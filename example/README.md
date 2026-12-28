# example

Minimal in-process KV cluster using `driver` (`NewFSStorage`, `Propose`/`Wait`, `ReadIndex`, `AddMember`/`RemoveMember`). Starts with a single bootstrapped node (`node 1`); add peers with `add <id>`.

## Run

```bash
go run ./example [-dir ./data]
```

If `-dir` is set, node data is kept on disk for inspection; otherwise a temporary directory is used and removed on exit.

## Files

- `main.go` — bootstraps `node 1` and starts the REPL.
- `cluster.go` — wires `driver.New` and exposes cluster operations (`Set`, `Get`, `Status`, `StopNode`, `StartNode`, `AddNode`, `RemoveNode`).
- `kv.go` — in-memory `driver.StateMachine` (`key=value` commands).
- `transport.go` — in-memory `driver.Transport` routing directly to peers' `Deliver`.
- `repl/` — interactive CLI (`repl.Run`).

## Commands

| Command             | Action                                           |
| ------------------- | ------------------------------------------------ |
| `set <key> <value>` | Write key on the leader (`Propose` + `Wait`).    |
| `get <key>`         | Linearizable read on the leader (`ReadIndex`).   |
| `status`            | Show role, term, commit index and membership.    |
| `stop <id>`         | Stop a node.                                     |
| `start <id>`        | Restart a stopped node from its `FSStorage` dir. |
| `add <id>`          | Start and add a new node (`AddMember`).          |
| `remove <id>`       | Remove a node (`RemoveMember`).                  |
| `transfer <id>`     | Transfer leadership to node (`Transfer`).        |
| `data [id]`         | Show KV data on node (default: leader).          |
| `log <id>`          | Inspect persisted segments (`DecodeSegment`).    |
| `seed <n>`          | Write `n` sample keys (`k1=v1`..`kn=vn`).        |
| `quit`              | Stop all nodes and exit.                         |
