package driver

import (
	"context"
	"io"

	"github.com/margynn/graft"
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
	Send(ctx context.Context, to graft.NodeID, payload []byte) error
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
	LastApplied(ctx context.Context) (graft.Index, error)

	// Apply applies command at index and persists index atomically with the state.
	Apply(ctx context.Context, index graft.Index, command []byte) ([]byte, error)
}

type Snapshotter interface {
	Snapshot(ctx context.Context) (graft.Index, io.ReadCloser, error)
	Restore(ctx context.Context, index graft.Index, reader io.Reader) error
}
