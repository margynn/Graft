# Design decisions

Format: **Problem → Decision → Rationale**. Status: ✅ done · ⏳ deferred · ❌ rejected.

## Core

### ✅ I/O-free state machine

- **Problem:** Raft logic mixed with network, disk and timers is hard to test and reason about.
- **Decision:** `Node.Step(Input) []Output`. Inputs: `Tick`, `Receive`, `Propose`. Outputs: `PersistState`, `PersistEntries`, `Commit`, `Send`, `ProposalResult`.
- **Rationale:** pure and deterministic; tests feed inputs and compare outputs, no mocks. Same model as tortue.

### ✅ Logical time (ticks)

- **Problem:** the core needs timeouts without reading a clock.
- **Decision:** `Tick` input; election timeout randomized in `[ElectionTicks, 2*ElectionTicks)` by a seeded PRNG; one tick = one heartbeat.
- **Rationale:** a seeded PRNG is pure state, so runs replay from a seed. The I/O layer maps a tick to a real duration (one constant). Safety never depends on timing (§5.6).

### ✅ Sealed sum types

- **Problem:** Go has no enums with data; a forgotten case fails silently.
- **Decision:** interfaces with an unexported marker (`role`, `Message`, `Input`, `Output`) + `//sumtype:decl`.
- **Rationale:** closed set of variants; `gochecksumtype` rejects non-exhaustive type switches.

### ✅ `Envelope{From, To, Message}`

- **Problem:** messages need routing without leaking protocol logic to the transport.
- **Decision:** `Envelope` = routing (built by the node), `Message` = content. No `CandidateID`/`LeaderID`: the sender is `Envelope.From`. A node drops envelopes with `To != id`.
- **Rationale:** the transport delivers envelopes unchanged (no fields to add). A single sender field means no inconsistent messages. If the transport authenticates peers, it checks `From`.

### ✅ PreVote + CheckQuorum

- **Problem:** a partitioned node bumps its term and deposes a healthy leader on return; a leader cut off from the majority believes it leads forever.
- **Decision:** PreVote (thesis §9.6): poll at `term+1` without changing state; peers refuse while a leader is alive. CheckQuorum (thesis §6.2): every `ElectionTicks` the leader steps down without a majority of responses.
- **Rationale:** each one alone can deadlock under partial partitions (Cloudflare 2020); together they are safe. Both always on.

### ✅ Synchronous core

- **Problem:** async persistence (`PersistDone`) and concurrent effects would add completion inputs and in-flight state to the core.
- **Decision:** `Step` is synchronous: every effect it returns is assumed done before the next `Step` that depends on it. No completion inputs for now.
- **Rationale:** the core stays pure and easy to test; the caller's contract is one rule (persist before send). Async is revisited only if latency requires it (see `PersistDone`).

### ✅ Fast backoff with a conflict hint

- **Problem:** after a log mismatch the leader steps `nextIndex` back one entry per round trip.
- **Decision:** a rejected `AppendEntriesResponse` carries `ConflictIndex`, `ConflictTerm` (§5.3, end of section). The leader retries after its last entry of `ConflictTerm`, else at `ConflictIndex`, clamped to `[matchIndex+1, nextIndex-1]`.
- **Rationale:** one round trip per conflicting term instead of per entry. Two fields on the wire.

### ✅ Bounded AppendEntries

- **Problem:** the leader sent the whole suffix from `nextIndex` in one message.
- **Decision:** at most `MaxBytesPerMsg` of entry data per message, but always at least one entry.
- **Rationale:** bounded message size; an entry larger than the limit still replicates instead of stalling.

## API

### ✅ `*Node` struct, not an interface

- **Problem:** what to expose publicly.
- **Decision:** concrete `*Node` (`NewNode`, `Step`, `Role`, `Term`, `Leader`). `NewNode` validates and returns an error.
- **Rationale:** "accept interfaces, return structs": adding methods never breaks callers; a single implementation exists. Callers define their own interfaces if needed.

### ✅ Restart via `NewNode` options

- **Problem:** a node always restarted at term 0 with an empty log.
- **Decision:** functional options: `WithSeed`, `WithHardState(PersistState)`, `WithEntries([]Entry)`. `NewNode` rejects entries not contiguous from index 1, with decreasing terms, or above the hard state term.
- **Rationale:** the caller passes back exactly what it persisted; no extra `Restore` constructor or `HardState` type. `commitIndex` restarts at 0 (volatile, Figure 2).

### ✅ No mutex

- **Problem:** concurrent misuse of `Node`.
- **Decision:** not thread-safe, documented. One goroutine drives the node; parallelism (disk, network) lives around it and feeds results back as inputs.
- **Rationale:** a mutex cannot enforce the persist-before-send ordering across Steps, and the core is µs vs ms of I/O. Scale out with one `Node` per Raft group (multi-raft).

### ✅ Persistence contract allows batching

- **Problem:** one fsync per Step collapses throughput.
- **Decision:** a `Send` must not leave before every earlier `PersistState` is stable. The caller may run several Steps, persist the latest state once, then send.
- **Rationale:** same safety as Figure 2, N inputs per fsync. Doc only, no code change.

### ❌ `Ready{Persist, Messages}` batch shape

- **Problem:** make the persist-then-send order obvious.
- **Decision:** rejected; keep an ordered `[]Output`.
- **Rationale:** the order still relies on the caller; we lose the uniform effect list for no real guarantee.

## Deferred

### ⏳ `PersistDone{Index}` input

- **Problem:** the leader waits for its fsync before sending AppendEntries: commit latency = fsync + RTT.
- **Decision:** let the leader send and write in parallel; the disk reports completion as `PersistDone{Index}`; the local write counts as one ack toward the majority (thesis §10.2.1). Also enables async writes on followers.
- **Rationale:** latency becomes max(fsync, RTT). Optimization only, safety unchanged. Not now: it breaks the synchronous core. Revisit only if latency matters.

### ⏳ Driver package (`graft/driver`)

- **Problem:** the core cannot check that the caller persisted before sending; misuse breaks safety silently.
- **Decision:** an optional package owning a synchronous event loop, taking `Storage` and `Transport` interfaces and enforcing the contract: persist every `Persist*` durably, then send. Restores the node with `NewNode` options. The core stays I/O-free.
- **Rationale:** the only real guard against misuse for users who don't need a custom loop. Synchronous first: simplest loop that is correct. Batching and async only after their contracts exist. Ship with `examples/`.

### ⏳ Crash simulation in `rafttest`

- **Problem:** nothing tests recovery from a crash between persist and send.
- **Decision:** the harness drops unpersisted state, restarts nodes from their last `PersistState`, and checks safety.
- **Rationale:** validates the persistence contract on the library side; needed anyway for replication.

### ⏳ InstallSnapshot, TimeoutNow

- **Problem:** log compaction (§7) and leadership transfer (thesis §3.10).
- **Decision:** message types reserved in comments in `message.go`; implemented after replication.
- **Rationale:** v1 scope is election and replication.

### ✅ Separate `PersistEntries` output

- **Problem:** the log must be durable before Sends, alongside term and vote.
- **Decision:** the handler that writes the log emits `PersistEntries{Entries}` before its Sends. `Entries` overwrite the stored log from `Entries[0].Index`; emitted only on change.
- **Rationale:** no per-Step tracking state, no fsync on heartbeats, idempotent replay. Truncation is implicit since Raft never truncates without appending.

### ✅ `Commit{Index}` instead of entries to apply

- **Problem:** the state machine must learn which entries are committed.
- **Decision:** emit `Commit{Index}`, last, when `commitIndex` advances. The caller reads entries from its persisted log and tracks `lastApplied`.
- **Rationale:** no copy or buffer in the core; storage stays the single source of truth. The caller must apply only after earlier `Persist*` are stable.
