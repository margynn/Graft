package driver

import (
	"context"
	"fmt"

	"github.com/margynn/graft"
)

// applier is the only user of the state machine. It applies committed batches off the
// loop, so a slow state machine does not delay ticks.
type applier struct {
	machine StateMachine
	applyc  <-chan commitBatch
	applied graft.Index
}

// commitBatch is committed entries, plus the result channel of those proposed here.
type commitBatch struct {
	entries []graft.Entry
	results map[graft.Index]chan<- []byte // nil when none (always, on followers)
}

// run applies batches in commit order (single goroutine).
func (a *applier) run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil

		case b := <-a.applyc:
			if err := a.apply(ctx, b); err != nil {
				return err
			}
		}
	}
}

// apply hands committed entries to the state machine, in order. An error is fatal: the
// entry is replayed after restart.
func (a *applier) apply(ctx context.Context, b commitBatch) error {
	for _, e := range b.entries {
		if e.Index <= a.applied {
			continue // already applied
		}
		if propose, ok := e.Content.(graft.EntryPropose); ok {
			data, err := a.machine.Apply(ctx, e.Index, propose.Data)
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
