package driver

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/margynn/graft"
)

// applier is the only user of the state machine. It applies committed batches off the
// loop, so a slow state machine does not delay ticks.
type applier struct {
	machine StateMachine
	applyc  <-chan []graft.Entry
	applied *atomic.Uint64 // written only here; read by Driver.WaitApplied
}

// run applies batches in commit order (single goroutine).
func (a *applier) run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil

		case entries := <-a.applyc:
			if err := a.apply(ctx, entries); err != nil {
				return err
			}
		}
	}
}

// apply hands committed entries to the state machine, in order. An error is fatal: the
// entry is replayed after restart.
func (a *applier) apply(ctx context.Context, entries []graft.Entry) error {
	for _, e := range entries {
		if e.Index <= graft.Index(a.applied.Load()) {
			continue // already applied
		}
		if propose, ok := e.Content.(graft.EntryPropose); ok {
			result, err := a.machine.Apply(ctx, e.Index, propose.Data)
			if err != nil {
				return fmt.Errorf("apply %d: %w", e.Index, err)
			}
			_ = result
		}
		a.applied.Store(uint64(e.Index))
	}
	return nil
}
