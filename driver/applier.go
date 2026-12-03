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
// entry is replayed after restart. No-ops (empty Data) are skipped.
func (a *applier) apply(ctx context.Context, entries []graft.Entry) error {
	for _, e := range entries {
		if e.Index <= graft.Index(a.applied.Load()) {
			continue // already applied
		}

		// No-ops skip Apply, so LastApplied may lag them: replaying a no-op is harmless.
		if len(e.Data) > 0 {
			if err := a.machine.Apply(ctx, e.Index, e.Data); err != nil {
				return fmt.Errorf("apply %d: %w", e.Index, err)
			}
		}
		a.applied.Store(uint64(e.Index))
	}
	return nil
}
