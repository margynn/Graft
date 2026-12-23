package driver

import (
	"context"
	"fmt"

	"github.com/margynn/graft/core"
)

// applier is the only user of the state machine. It applies committed batches off the
// loop, so a slow state machine does not delay ticks.
type applier struct {
	machine      StateMachine
	snapshotter  Snapshotter
	applied      core.Index
	applyc       <-chan commitBatch
	restorec     <-chan restoreReq
	snapshotDone chan<- core.Index
}

// commitBatch is committed entries, plus the result channel of those proposed here.
type commitBatch struct {
	entries  []core.Entry
	results  map[core.Index]chan<- []byte // nil when none (always, on followers)
	snapshot bool                         // snapshot after applying this batch
}

type restoreReq struct {
	from  core.NodeID
	index core.Index
	done  chan error
}

// run applies batches in commit order (single goroutine).
func (a *applier) run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil

		case req := <-a.restorec:
			if req.index <= a.applied {
				req.done <- nil
				continue
			}
			err := a.snapshotter.Restore(ctx, req.from, req.index)
			if err == nil {
				a.applied = req.index
			}
			req.done <- err

		case b := <-a.applyc:
			if err := a.apply(b); err != nil {
				return err
			}
			if b.snapshot {
				a.snapshot(ctx)
			}
		}
	}
}

// apply hands committed entries to the state machine, in order. An error is fatal: the
// entry is replayed after restart.
func (a *applier) apply(b commitBatch) error {
	for _, e := range b.entries {
		if e.Index <= a.applied {
			continue // already applied
		}
		if propose, ok := e.Content.(core.EntryPropose); ok {
			data, err := a.machine.Apply(e.Index, propose.Data)
			if err != nil {
				return fmt.Errorf("apply %d: %w", e.Index, err)
			}
			if result, ok := b.results[e.Index]; ok {
				result <- data
			}
		}
		a.applied = e.Index
	}
	return nil
}

// snapshot never blocks: snapshotDone has capacity 1 and loop allows one in flight.
func (a *applier) snapshot(ctx context.Context) {
	idx, err := a.snapshotter.Snapshot(ctx)
	if err != nil {
		//  a.log.Warn("snapshot failed", slog.Any("err", err))
		idx = 0 // loop: no compaction
	}
	a.snapshotDone <- idx
}
