package driver

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	"github.com/margynn/graft/core"
)

// applier is the only user of the state machine and the Snapshotter: Apply, Snapshot and
// Restore never run concurrently. It works off the loop, so a slow state machine does not
// delay ticks. It decides nothing: it runs what the core asks and reports the outcome.
type applier struct {
	machine     StateMachine
	snapshotter Snapshotter // nil: the core never asks for a Snapshot; a Restore fails
	applied     core.Index
	gate        *appliedGate
	applyc      <-chan commitBatch
	requests    <-chan core.Output // from the loop: Snapshot, Restore (one of each at a time)
	replies     chan<- core.Input  // to the loop: Snapshotted, Restored; never blocks (capacity 2)
	log         *slog.Logger
}

type appliedGate struct {
	mu      sync.Mutex
	applied core.Index
	ch      chan struct{}
}

func (g *appliedGate) advance(idx core.Index) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if idx > g.applied {
		g.applied = idx
		close(g.ch)
		g.ch = make(chan struct{})
	}
}

// commitBatch is committed entries, plus the result channel of those proposed here.
type commitBatch struct {
	entries []core.Entry
	results map[core.Index]chan<- []byte // nil when none (always, on followers)
}

// run applies batches in commit order and serves the core's Snapshot and Restore requests
// (single goroutine). A failed Snapshot or Restore is reported to the core, never fatal.
func (a *applier) run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil

		case b := <-a.applyc:
			if err := a.apply(b); err != nil {
				return err
			}

		case req := <-a.requests:
			a.replies <- a.serve(ctx, req)
		}
	}
}

// serve runs a core request and returns the core's answer, success or not.
func (a *applier) serve(ctx context.Context, req core.Output) core.Input {
	switch r := req.(type) {
	case *core.Snapshot:
		idx, err := a.snapshot(ctx)
		if err != nil {
			a.log.Warn("snapshot failed", slog.Any("err", err))
		}
		return &core.Snapshotted{Index: idx, Success: err == nil}

	case *core.Restore:
		err := a.restore(ctx, r)
		if err != nil {
			a.log.Warn("restore failed", slog.Any("err", err))
		}
		return &core.Restored{Index: r.Index, Success: err == nil}

	default:
		return nil
	}
}

// apply hands committed entries to the state machine, in order. An error is fatal: the
// entry is replayed after restart.
func (a *applier) apply(b commitBatch) error {
	for _, e := range b.entries {
		if e.Index <= a.applied {
			continue // already applied
		}

		switch c := e.Content.(type) {
		case core.EntryNoop:
			// nothing to do

		case core.EntryPropose:
			data, err := a.machine.Apply(e.Index, c.Data)
			if err != nil {
				return fmt.Errorf("apply %d: %w", e.Index, err)
			}
			if result, ok := b.results[e.Index]; ok {
				result <- data
			}

		case core.EntryConfig:
			if result, ok := b.results[e.Index]; ok {
				result <- nil
			}
		}

		a.applied = e.Index
	}
	a.gate.advance(a.applied)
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
func (a *applier) restore(ctx context.Context, r *core.Restore) error {
	if r.Index <= a.applied {
		return nil
	}
	if a.snapshotter == nil { // misconfigured cluster: a leader has one, this node not
		return fmt.Errorf("restore %d: no Snapshotter configured", r.Index)
	}
	if err := a.snapshotter.Restore(ctx, r.From, r.Index); err != nil {
		return fmt.Errorf("restore %d: %w", r.Index, err)
	}
	a.applied = r.Index
	a.gate.advance(a.applied)
	return nil
}

func (g *appliedGate) wait(ctx context.Context, idx core.Index) error {
	for {
		g.mu.Lock()
		if g.applied >= idx {
			g.mu.Unlock()
			return nil
		}
		ch := g.ch
		g.mu.Unlock()

		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
