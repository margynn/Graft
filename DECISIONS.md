# Design decisions

Format: **Problem → Decision → Tradeoff**. Status: ✅ done · ⏳ deferred · ❌ rejected.

## Core

### ✅ I/O-free state machine

- **Problem:** Raft mixed with disk, network and timers is hard to test.
- **Decision:** `Node.Step(Input) []Output`. Inputs: `Tick`, `Receive`, `Propose`, `TransferLeadership`. Outputs: `Persist`, `Commit`, `Send`, `ProposalResult`.
- **Tradeoff:** the caller performs every effect, in order.

### ✅ Logical time

- **Problem:** timeouts without a clock.
- **Decision:** `Tick` input; election timeout randomized in `[ElectionTicks, 2*ElectionTicks)` by a seeded PRNG.
- **Tradeoff:** the driver maps a tick to a duration. Runs replay from a seed.

### ✅ Sealed sum types

- **Problem:** Go has no enums with data.
- **Decision:** interfaces with an unexported marker + `//sumtype:decl`.
- **Tradeoff:** needs `gochecksumtype` to reject non-exhaustive switches.

### ✅ `Envelope{From, To, Message}`

- **Problem:** routing without protocol logic in the transport.
- **Decision:** the node builds the envelope; the sender is `From` only.
- **Tradeoff:** the transport must authenticate peers to trust `From`.

### ✅ Synchronous core

- **Problem:** async effects add completion inputs and in-flight state.
- **Decision:** every returned effect is done before the next dependent `Step`.
- **Tradeoff:** commit latency includes the leader's fsync (see `PersistDone`).

### ✅ Single `Persist` output

- **Problem:** term, vote and log must be durable before any `Send`.
- **Decision:** `Persist{Term, VotedFor, Entries}`; `Entries` replace the log from `Entries[0].Index`, nil if unchanged.
- **Tradeoff:** idempotent replay; outputs of several Steps merge into one write.

### ✅ `Commit{Index, Entries}`

- **Problem:** the state machine must learn what is committed.
- **Decision:** emit the newly committed entries; the caller applies them once earlier `Persist` are stable.
- **Tradeoff:** a copy per commit, but no read-back from storage.

## Protocol

### ✅ PreVote + CheckQuorum

- **Problem:** a rejoining node deposes a healthy leader; an isolated leader never steps down.
- **Decision:** both always on (thesis §9.6, §6.2).
- **Tradeoff:** one extra round trip before an election.

### ✅ Fast backtracking

- **Problem:** `nextIndex` steps back one entry per round trip.
- **Decision:** rejections carry `ConflictIndex`, `ConflictTerm` (§5.3).
- **Tradeoff:** two fields on the wire.

### ✅ Bounded AppendEntries

- **Problem:** the whole suffix in one message.
- **Decision:** at most `MaxBytesPerMsg` of data, always at least one entry.
- **Tradeoff:** more round trips to catch up a lagging follower.

### ✅ Leadership transfer

- **Problem:** hand over leadership without waiting for a timeout.
- **Decision:** `TransferLeadership` input, `TimeoutNow` message (thesis §3.10); proposals redirect to the transferee.
- **Tradeoff:** proposals are rejected during the transfer.

## API

### ✅ `*Node` struct, no mutex

- **Problem:** what to expose; concurrent misuse.
- **Decision:** concrete `*Node` (`NewNode`, `Step`, `Role`, `Leader`), not thread-safe: one goroutine drives it.
- **Tradeoff:** the caller serializes access; scale out with one `Node` per group.

### ✅ Restart via options

- **Problem:** restart from persisted state.
- **Decision:** `WithState(Persist)`, `WithAppliedIndex(Index)`, `WithSeed`. `NewNode` validates the log.
- **Tradeoff:** `commitIndex` restarts at the applied index (volatile otherwise).

### ❌ `Ready{Persist, Messages}`

- **Problem:** make persist-then-send obvious.
- **Decision:** rejected; keep an ordered `[]Output`.
- **Tradeoff:** the order still relies on the caller.

## Driver

### ✅ Driver package

- **Problem:** misusing the persist-before-send contract breaks safety silently.
- **Decision:** `driver` runs the `Node` over `Storage`, `Transport`, `StateMachine`.
- **Tradeoff:** one fixed loop; custom loops use the core directly.

### ✅ Batching

- **Problem:** one fsync per input caps throughput at 1 / fsync latency.
- **Decision:** drain queued inputs (up to `maxBatchSize`), Step each, merge `Persist`, write once, then send and commit.
- **Tradeoff:** the first input of a batch waits for the others' Steps (µs).

### ✅ `Execute` returns the state machine result

- **Problem:** `Propose` returned before replication; callers polled `WaitApplied`.
- **Decision:** `Execute(ctx, cmd) ([]byte, error)` returns once applied. The loop maps ID → index (with term) → result channel; the applier answers.
- **Tradeoff:** only `NotLeaderError` and `ErrProposalLost` are safe to retry; any other error has an unknown outcome.

### ✅ Separate applier

- **Problem:** a slow state machine delays ticks and heartbeats.
- **Decision:** apply in its own goroutine; it owns `applied`, nothing is shared.
- **Tradeoff:** a `commitBatch` carries entries and result channels.

### ✅ Journal storage

- **Problem:** durable state over a key-value `Storage`.
- **Decision:** one immutable segment per write; `meta` marks the first live one; restart replays segments.
- **Tradeoff:** compaction needed to bound replay.

## Testing

### ✅ Simulation harness (`internal/harness`)

- **Problem:** nothing tests safety under faults.
- **Decision:** deterministic cluster with drop, duplicate, reorder, delay, crash, restart; checks Figure 3 invariants; fuzzed by seed.
- **Tradeoff:** log matching is O(nodes²) per tick: keep clusters small.

## Deferred

### ⏳ `PersistDone{Index}` input

- **Problem:** commit latency = leader fsync + RTT + follower fsync.
- **Decision:** leader sends while writing; counts itself once durable (thesis §10.2.1).
- **Tradeoff:** breaks the synchronous core. Only if latency matters.

### ⏳ InstallSnapshot, compaction

- **Problem:** the log grows without bound (§7).
- **Decision:** after membership and learners.
- **Tradeoff:** `Execute` must handle an index skipped by a snapshot.

### ⏳ Client deduplication

- **Problem:** a retried `Execute` with unknown outcome may apply twice.
- **Decision:** client ID + sequence in the command (§8).
- **Tradeoff:** session state in the state machine.
