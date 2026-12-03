// Driver package provide the interface to run a Raft node.
//
// The core (graft.Node) is pure and synchronous; the driver performs its I/O. One rule
// drives everything: the loop never waits on the network, only on its own durable I/O.
//
// Goroutines:
//   - run: the only owner of the Node. Steps ticks and inbound messages, then performs
//     the outputs: persist first (one Put), then send and commit.
//   - receive: reads the transport, decodes, feeds the inbox.
//   - applier: applies committed entries to the state machine, in commit order.
//   - one sender per peer: drains its mailbox into the transport, with a timeout.
//
// Backpressure, per boundary:
//   - ticks: a late tick is dropped by time.Ticker; logical time slows down.
//   - inbound: receive blocks on a full inbox, pushing back on the transport. Nothing lost.
//   - outbound: a full mailbox drops the newest message. Raft tolerates loss and reordering,
//     and resends every tick; a slow peer never slows the loop or other peers.
//   - commits: never dropped. The loop blocks only when the state machine is far behind.
//
// Storage: the Node's memory is the source of truth; storage is a write-only journal,
// read back only by New. Each persisting Step writes one immutable segment (seg/<n>);
// meta marks the first live one. Restart replays live segments in order; compaction
// moves meta forward and deletes what it no longer reaches.
//
// Restart: the state machine keeps its durable state; applied resumes at LastApplied,
// which also seeds the commit index (applied implies committed).
//
// Batching: one Step yields at most one durable write (one Put, none when nothing was
// persisted) and one batch of committed entries for the applier.
//
// Errors: storage and state machine errors are fatal (they stop every goroutine, Stop
// returns the cause). Transport and codec errors never are: the message is dropped.

// driver runs a graft.Node: it performs storage, transport and state machine I/O.
//
// driver is only the public API and the lifecycle: the Node lives in loop, the state
// machine in applier, the transport in the receive and send goroutines.
package driver
