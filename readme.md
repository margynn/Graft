# Graft

[Raft](raft.pdf) consensus in Go.

Features done:

- pre-vote
- check quorum
- fast-log backtracking
- leadership transfer
- snapshot / compaction
- non voting replica / learners
- membership change

Features planed:

- optimistic replication
- quorum read

---

# Design decisions

Format: **Problem → Decision → Tradeoff**. Status: ✅ done

## Core

### ✅ Pure, synchronous state machine

- **Problem:** Raft mixed with disk, network and timers is hard to test and reason about.
- **Decision:** `*core.Node` has no I/O, no clock, and no mutex. `Step(Input) []Output` returns ordered effects (`Persist`, `Commit`, `Send`, `Result`, `Snapshot`, `Restore`) that the caller executes before dependent steps.
- **Tradeoff:** single-goroutine ownership; commit latency includes leader fsync.

### ✅ Logical time

- **Problem:** timeouts without a wall clock.
- **Decision:** `Tick` input; election timeout randomized in `[ElectionTicks, 2*ElectionTicks)` from a seeded PRNG.
- **Tradeoff:** driver maps ticks to durations; runs replay deterministically from a seed.

### ✅ Single `Persist` output

- **Problem:** term, vote, snapshot metadata and log must be durable before any `Send`.
- **Decision:** `Persist` carries the delta to store; consecutive `Step` outputs merge into one write.
- **Tradeoff:** idempotent replay; caller must enforce persist-before-send.

### ✅ Restart via options

- **Problem:** restore a node from durable state.
- **Decision:** `WithState(*Persist)` + `WithAppliedIndex(Index)`. `commitIndex` resumes at `applied`; `driver.WithBootstrap()` initializes a fresh single-node cluster.
- **Tradeoff:** uncommitted/unapplied volatile state is reconstructed via Raft.

## Protocol

### ✅ PreVote + CheckQuorum

- **Problem:** a partitioned node disrupts a healthy leader; an isolated leader stays leader.
- **Decision:** both always enabled (thesis §9.6, §6.2).
- **Tradeoff:** one extra round trip before an election.

### ✅ Fast backtracking & bounded `AppendEntries`

- **Problem:** 1-entry rollback is slow; unbounded suffixes blow up messages.
- **Decision:** `ConflictIndex`/`ConflictTerm` hints (§5.3) and `MaxBytesPerMsg` cap (always ≥ 1 entry).
- **Tradeoff:** extra wire fields; more round trips to catch up lagging followers.

### ✅ Leadership transfer

- **Problem:** move leadership cleanly without waiting for an election timeout.
- **Decision:** `TransferLeadership` input + `TimeoutNow` message (§3.10).
- **Tradeoff:** proposals are rejected while a transfer is in flight.

### ✅ Snapshots & log compaction

- **Problem:** the log grows without bound (§7).
- **Decision:** `core` decides when (`Snapshot`/`Restore`/`InstallSnapshot`); `driver.Snapshotter` owns snapshot bytes, transfer and retention.
- **Tradeoff:** driver never sees snapshot data; `Snapshotter` must handle chunking, retries and atomic restore.

### ✅ Single-server membership changes & learners

- **Problem:** adding or removing nodes without joint consensus or availability disruption while a new node catches up (§4.1, §4.2.1).
- **Decision:** `AddMember` adds the node as a non-voting `Learner`; once caught up (`matchIndex >= commitIndex`), the leader automatically promotes it to `Voter`. `EntryConfig` activates on append with at most one uncommitted config change at a time; leader self-removal is rejected (transfer first).
- **Tradeoff:** one config change at a time; uncommitted config entries roll back on log truncation.

## Driver

### ✅ Batched event loop & separate applier

- **Problem:** one fsync per input caps throughput; slow state machines delay heartbeats.
- **Decision:** drain queued inputs, merge `Persist` into one durable write, then send and hand commits to a dedicated applier goroutine.
- **Tradeoff:** bounded queues apply backpressure on inbound traffic and drop outbound messages (Raft retries).

### ✅ `Execute` waits for local apply, no leader forwarding

- **Problem:** callers need the state machine result; followers cannot commit.
- **Decision:** `Execute(ctx, cmd)` blocks until applied locally and returns `NotLeaderError{Leader}` on non-leaders.
- **Tradeoff:** `Transport` stays unidirectional; RPC/client layer handles redirection. Only `NotLeaderError` and `ErrProposalLost` are safe to retry — non-idempotent deduplication belongs in `StateMachine`.

### ✅ Journal over key-value `Storage`

- **Problem:** durable log over a minimal `Put`/`Get`/`Delete`/`List` interface.
- **Decision:** one immutable `seg_` segment per write carrying full hard state (`Term`, `VotedFor`, `Snapshot*`, `Config`, `Entries`); compaction writes a base segment and deletes obsolete earlier segments.
- **Tradeoff:** restart replays live segments in order.

### ✅ Deterministic simulation (`core/test/harness`)

- **Problem:** verify Raft safety under faults and dynamic membership.
- **Decision:** deterministic cluster with drop, duplicate, reorder, delay, crash, restart, and live `AddMember`/`RemoveMember`; checks Figure 3 invariants, fuzzed by seed.
- **Tradeoff:** log-matching checks are O(nodes²) per tick; keep simulated clusters small.
