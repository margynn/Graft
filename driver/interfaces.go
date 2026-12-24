package driver

import (
	"context"

	"github.com/margynn/graft/core"
)

// Storage is a durable key -> blob store. The driver owns every key and byte; the
// implementer only stores them. Put and Delete must be atomic.
type Storage interface {
	// Put replaces key's value.
	Put(ctx context.Context, key string, value []byte) error

	// Get returns key's value, or nil and no error if key is absent.
	Get(ctx context.Context, key string) ([]byte, error)

	// Delete removes key. Deleting an absent key is not an error.
	Delete(ctx context.Context, key string) error

	// List returns every key, in any order.
	List(ctx context.Context) ([]string, error)
}

// Transport moves opaque bytes between nodes.
type Transport interface {
	// Send delivers payload to node to. May block until ctx's deadline.
	Send(ctx context.Context, to core.NodeID, payload []byte) error
}

// StateMachine applies committed commands, in log order, on every node.
//
// Apply must be deterministic and persist index atomically with its effects. Business
// failures (key not found, CAS mismatch) belong in the machine, keyed by index; a
// returned error is fatal and stops the node (the command is replayed after restart).
//
// Deduplication: the driver never passes the same index twice (replays below
// LastApplied are skipped), but a client retry after an unknown outcome is a new entry
// with a new index. A machine with non-idempotent commands (INCR, append) must dedup
// them itself: carry a unique ID in command, persist seen IDs atomically with the
// state, and evict them deterministically (by index, never by wall clock).
type StateMachine interface {
	// LastApplied returns the last index whose effects are durable, persisted atomically
	// with the state; 0 for an in-memory machine. It may lag (only proposals reach Apply,
	// entries are replayed), never lead.
	LastApplied(ctx context.Context) (core.Index, error)

	// Apply applies command at index and persists index atomically with the state.
	Apply(index core.Index, command []byte) ([]byte, error)
}

// Snapshotter takes and installs snapshots of the StateMachine's state, so the driver can
// compact the log. Optional: see WithSnapshotter.
//
// The driver decides when; the Snapshotter moves the bytes. Transfer (chunks, retries,
// resume after a crash, peers or an external store such as S3) and retention are owned
// by the implementation: the driver never sees snapshot data.
//
// The driver never calls Snapshot, Restore and Apply concurrently.
type Snapshotter interface {
	// Snapshot makes the StateMachine's current state durable as a snapshot and returns
	// the index it covers (LastApplied at that time). Once it returns, the driver may
	// drop log entries up to that index: the snapshot must stay available to peers until
	// a newer one replaces it, as a lagging follower may Restore it at any time.
	Snapshot(ctx context.Context) (core.Index, error)

	// Restore replaces the StateMachine's state with the snapshot at exactly index (not a
	// later one: the log adopts index with the leader's term for it), fetched from peer
	// from (a hint: usually the leader; None when unknown) or from any other source. It
	// must be atomic: afterwards LastApplied returns index, never a partial state. It may
	// take long and must honor ctx.
	//
	// An error is not fatal: the node drops this snapshot and waits for the leader to
	// offer one again, possibly newer. Only at startup (log compacted past LastApplied)
	// is an error fatal: New fails.
	Restore(ctx context.Context, from core.NodeID, index core.Index) error
}
