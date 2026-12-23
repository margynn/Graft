package driver

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/margynn/graft/core"
)

// applier is the only user of the state machine. It applies committed batches off the
// loop, so a slow state machine does not delay ticks.
type applier struct {
	machine     StateMachine
	snapshotter Snapshotter
	applied     core.Index
	applyc      <-chan commitBatch
	restorec    <-chan core.Restore
	out         chan<- core.Input // to the loop: Compact, Restored; never blocks (capacity 2)
	log         *slog.Logger
}

// commitBatch is committed entries, plus the result channel of those proposed here.
type commitBatch struct {
	entries  []core.Entry
	results  map[core.Index]chan<- []byte // nil when none (always, on followers)
	snapshot bool                         // signal to create snapshot
}

// run applies batches in commit order (single goroutine).
func (a *applier) run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil

		case r := <-a.restorec:
			err := a.restore(ctx, r)
			if err != nil {
				a.log.Warn("restore failed", slog.Any("err", err))
			}
			a.out <- &core.Restored{Index: r.Index, Success: err == nil}

		case b := <-a.applyc:
			if err := a.apply(b); err != nil {
				return err
			}
			if !b.snapshot {
				continue
			}
			idx, err := a.snapshot(ctx)
			if err != nil {
				a.log.Warn("snapshot failed", slog.Any("err", err))
				continue // see below: loop must still learn it ended
			}
			a.out <- &core.Compact{Index: idx}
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

// snapshot persists the state machine and returns the index it covers.
func (a *applier) snapshot(ctx context.Context) (core.Index, error) {
	idx, err := a.snapshotter.Snapshot(ctx)
	if err != nil {
		return 0, fmt.Errorf("snapshot: %w", err)
	}
	return idx, nil
}

// restore replaces the state machine with r's snapshot, unless already past it
// (entries <= applied are skipped too, so commits and restores may come in any order).
func (a *applier) restore(ctx context.Context, r core.Restore) error {
	if r.Index <= a.applied {
		return nil
	}
	if err := a.snapshotter.Restore(ctx, r.From, r.Index); err != nil {
		return fmt.Errorf("restore %d: %w", r.Index, err)
	}
	a.applied = r.Index
	return nil
}
