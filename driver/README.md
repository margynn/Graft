# Driver

Runs a `core.Node`: ticks, durable storage, peer messaging and application of committed commands. You provide three adapters; the driver handles the Raft runtime.

## How it works

```mermaid
flowchart LR
    Inputs[Execute / Deliver / ticks] --> Loop[Raft event loop]
    Loop -->|1. Persist| Storage[Storage]
    Loop -->|2. Send| Peers[Per-peer senders]
    Loop -->|3. Apply commits| FSM[StateMachine]
    FSM -->|Result| Client[Execute caller]
```

Only the event loop accesses the Raft core. It batches queued inputs and persists their changes before sending messages or handing commits to the ordered applier. `Execute` returns after local application. On restart, `New` restores the journal and resumes from the machine's durable applied index.

## Advantages

- **Batched writes:** queued inputs share one durable journal write.
- **Peer isolation:** independent senders keep slow peers off the event loop.
- **Bounded queues:** inbound traffic applies backpressure; full outbound queues drop messages for Raft to retry. Committed entries are never dropped.
- **Explicit recovery:** storage and machine errors stop the driver; transport failures do not. Slow storage or application still limits progress.

## Public API

| API                                                    | Role                                                                          |
| ------------------------------------------------------ | ----------------------------------------------------------------------------- |
| `New(id, storage, transport, machine, opts...)`        | Restore and start a `*D`.                                                               |
| `D.Propose(ctx, command)` / `Proposal.Wait(ctx)`       | Replicate, apply and return the local result. No automatic leader forwarding.           |
| `D.ReadIndex(ctx)`                                     | Confirm leadership with a quorum and wait until applied; local reads are linearizable.  |
| `D.WaitApplied(ctx, index)`                            | Block until the state machine has applied at least `index`.                             |
| `D.AddMember(ctx, node)` / `D.RemoveMember(ctx, node)` | Propose a cluster membership change.                                                    |
| `D.Deliver(ctx, payload)`                              | Receive peer traffic from your transport.                                               |
| `D.Transfer(ctx, to)`                                  | Ask the leader to hand leadership to `to`; returns once queued.                         |
| `D.Status()`                                           | Read the local durable-state view; it may be stale.                                     |
| `D.Done()` / `D.Stop()`                                | Observe shutdown / stop, wait and return any fatal error.                               |

Adapters:

- `Storage`: `Put`, `Get`, `Delete`, `List`. `Put` and `Delete` must be atomic and durable.
- `Transport`: `Send`. Route bytes to the peer's `Deliver`, honor deadlines and authenticate peers.
- `StateMachine`: `LastApplied`, `Apply`. Apply deterministically; persist the applied index atomically with its effects. Business failures belong in the result, not the returned error.
- `Snapshotter` (optional): `Snapshot`, `Restore`. Enables log compaction and snapshot installation.

Options: `WithTickInterval` (default `100ms`), `WithSendTimeout` (`250ms`), `WithSnapshotter` (none), `WithSnapshotThreshold` (`64 MiB`), `WithLogger` (discard). `DecodeSegment` decodes a stored segment, for tools that inspect Storage. Codecs live in `driver/codec`.

**Retries:** `NotLeaderError` (with a leader hint) and `ErrProposalLost` are safe to retry. Other errors, including cancellation, leave the outcome unknown: the command may still be applied.

## Example

See [`examples/kv`](../examples/kv)
