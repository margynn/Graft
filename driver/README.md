# driver

Runs a `core.Node`: drives ticks, persists state to `Storage`, sends peer messages over `Transport`, and applies committed entries to `StateMachine`.

## API

| Symbol                                                 | Role                                                                                   |
| ------------------------------------------------------ | -------------------------------------------------------------------------------------- |
| `New(id, storage, transport, machine, opts...)`        | Restore state from `storage` and start a `*D`.                                         |
| `NewFSStorage(dir)`                                    | File-backed `Storage` implementation.                                                  |
| `D.Propose(ctx, command)` / `Proposal.Wait(ctx)`       | Append `command` on the leader and wait for local application.                         |
| `D.ReadIndex(ctx)`                                     | Confirm leadership with a quorum and wait until applied; local reads are linearizable. |
| `D.WaitApplied(ctx, index)`                            | Block until the state machine has applied at least `index`.                            |
| `D.AddMember(ctx, node)` / `D.RemoveMember(ctx, node)` | Propose a cluster membership change.                                                   |
| `D.Transfer(ctx, to)`                                  | Ask the leader to hand leadership to `to`; returns once queued.                        |
| `D.Deliver(ctx, payload)`                              | Feed inbound peer traffic from your transport.                                         |
| `D.Status()`                                           | Local durable-state view (may be stale).                                               |
| `D.Done()` / `D.Stop()`                                | Observe shutdown / stop all goroutines and return any fatal error.                     |
| `DecodeSegment(b)`                                     | Decode a stored journal segment (for inspection tools).                                |

## Adapters

- `Storage`: `Put`, `Get`, `Delete`, `List` (`Put` and `Delete` must be atomic and durable).
- `Transport`: `Send(ctx, to, payload)` (route bytes to the peer's `Deliver`; authenticate peers).
- `StateMachine`: `LastApplied(ctx)`, `Apply(index, command)` (deterministic; persist applied index atomically with state; return business errors in the result bytes).
- `Snapshotter` (optional): `Snapshot(ctx)`, `Restore(ctx, from, index)`.

## Options

- `WithBootstrap()` — initialize a single-node cluster on empty storage.
- `WithTickInterval(d)` — heartbeat tick interval (default `100ms`).
- `WithSendTimeout(d)` — per-message send deadline (default `250ms`).
- `WithSnapshotter(s)` — enable log compaction and snapshot installation.
- `WithSnapshotThreshold(bytes)` — log size triggering a snapshot (default `64 MiB`).
- `WithLogger(l)` — structured logger (default discard).

## Errors

- `*NotLeaderError` (with `Leader` hint) and `ErrProposalLost`: safe to retry.
- `ErrStopped` or other errors (including context cancellation): outcome unknown.

## Example

See [`example`](../example).
