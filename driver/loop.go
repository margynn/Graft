package driver

import (
	"context"
	"slices"
	"sync/atomic"
	"time"

	"github.com/margynn/graft/core"
)

// loop is the only owner of the Node: Driver holds no reference to it, so nothing else
// can step it. It gets only what it uses.
type loop struct {
	node    *core.Node
	journal *journal
	status  *atomic.Pointer[core.Status] // read by D.Status
	tick    time.Duration

	reqc     <-chan core.Input
	proposec <-chan proposal

	// To and from the applier: committed batches, and the core's Snapshot and Restore
	// requests (one at a time each), answered on replies.
	applyc   chan<- commitBatch
	requests chan<- core.Output // Snapshot, Restore
	replies  <-chan core.Input  // Snapshotted, Restored

	nextID   uint64
	inflight map[uint64]proposal   // waiting for ProposalResult, by ID
	pending  map[core.Index]waiter // accepted, waiting for Commit, by index

	sender  sender
	sending map[core.NodeID]chan struct{}     // per-peer semaphore, created on first send
	spawn   func(func(context.Context) error) // the driver's: tracked by its WaitGroup
}

type waiter struct {
	term   core.Term
	result chan<- []byte
}

const maxBatchSize = 256

func (l *loop) run(ctx context.Context) error {
	ticker := time.NewTicker(l.tick)
	defer ticker.Stop()

	batch := make([]core.Input, 0, maxBatchSize)
	for {
		// Block for the first input: an empty loop would spin.
		var in core.Input
		select {
		case <-ticker.C:
			in = &core.Tick{}
		case req := <-l.reqc:
			in = req
		case p := <-l.proposec:
			in = l.propose(p)
		case in = <-l.replies:
		case <-ctx.Done():
			return nil
		}
		batch = append(batch[:0], in)

		// Then take what queued up meanwhile, without waiting.
	drain:
		for len(batch) < maxBatchSize {
			select {
			case <-ticker.C:
				batch = append(batch, &core.Tick{})
			case input := <-l.reqc:
				batch = append(batch, input)
			case p := <-l.proposec:
				batch = append(batch, l.propose(p))
			default:
				break drain
			}
		}

		if err := l.step(ctx, batch); err != nil {
			return err
		}
	}
}

// propose registers p's reply and returns its input.
func (l *loop) propose(p proposal) core.Input {
	l.nextID++
	l.inflight[l.nextID] = p
	return &core.Propose{
		ID:   l.nextID,
		Data: p.data,
	}
}

// step steps the Node over inputs, makes the resulting state durable with one write,
// then performs the outputs in phases, one kind each, in emission order within a kind.
// Nothing leaves the loop before the write (Figure 2).
func (l *loop) step(ctx context.Context, inputs []core.Input) error {
	outs := make([]core.Output, 0, len(inputs))
	for _, in := range inputs {
		outs = append(outs, l.node.Step(in)...)
	}

	// 1. Persist: one write for the whole batch.
	var persist *core.Persist
	each(outs, func(p *core.Persist) {
		if persist == nil { // once: later Persists merge into it
			persist = &core.Persist{
				Term:          0,
				VotedFor:      core.None,
				SnapshotIndex: 0,
				SnapshotTerm:  0,
				Entries:       nil,
			}
		}
		mergePersist(persist, *p)
	})
	if persist != nil {
		if err := l.journal.write(ctx, *persist); err != nil {
			return err
		}
	}
	l.publishStatus()

	// 2. Then everything else, now that it is durable.
	each(outs, l.onProposalResult)
	each(outs, func(s *core.Send) { l.onSend(s.Envelope) })
	each(outs, func(c *core.Commit) { l.onCommit(ctx, c.Entries) })
	each(outs, func(r *core.Restore) { l.requests <- r })
	each(outs, func(s *core.Snapshot) { l.requests <- s })
	return nil
}

// each calls fn on every output of type T, in emission order.
func each[T core.Output](outs []core.Output, fn func(T)) {
	for _, o := range outs {
		if t, ok := o.(T); ok {
			fn(t)
		}
	}
}

// handled lists every Output kind step performs. Never called: it exists for the
// gochecksumtype linter, which fails when the core adds a kind, so step cannot drop it
// silently. Add a phase to step, then the kind here.
var _ = handled

func handled(o core.Output) {
	switch o.(type) {
	case *core.Persist, *core.Send, *core.ProposalResult, *core.Commit,
		*core.Restore, *core.Snapshot:
	}
}

// publishStatus exposes the node's status to D.Status, only if it changed.
func (l *loop) publishStatus() {
	if s := l.node.Status(); s != *l.status.Load() {
		l.status.Store(&s)
	}
}

// mergePersist folds p into acc, as if both were written in order: the last Term and
// VotedFor win, and p's entries replace acc's suffix from their first index on.
func mergePersist(acc *core.Persist, p core.Persist) {
	acc.Term, acc.VotedFor = p.Term, p.VotedFor
	if p.SnapshotIndex > acc.SnapshotIndex { // base: replaces the whole log
		acc.SnapshotIndex, acc.SnapshotTerm = p.SnapshotIndex, p.SnapshotTerm
		acc.Entries = p.Entries
		return
	}
	if len(p.Entries) == 0 {
		return // log unchanged
	}
	if len(acc.Entries) == 0 || p.Entries[0].Index <= acc.Entries[0].Index {
		acc.Entries = p.Entries
		return
	}
	keep := p.Entries[0].Index - acc.Entries[0].Index
	// Concat, not append: acc.Entries may alias a slice owned by the Node.
	acc.Entries = slices.Concat(acc.Entries[:keep], p.Entries)
}

// onSend delivers env in the background, at most maxInflight Sends per peer: a slow
// peer drops its own envelopes, never blocks the loop or other peers.
func (l *loop) onSend(env core.Envelope) {
	sem, ok := l.sending[env.To]
	if !ok {
		sem = make(chan struct{}, maxInflight)
		l.sending[env.To] = sem
	}

	select {
	case sem <- struct{}{}:
		l.spawn(func(ctx context.Context) error {
			defer func() { <-sem }()
			l.sender.deliver(ctx, env)
			return nil
		})
	default: // peer saturated: drop, Raft resends
	}
}

func (l *loop) onCommit(ctx context.Context, entries []core.Entry) {
	b := commitBatch{
		entries: entries,
		results: nil,
	}
	for _, e := range entries {
		wait, ok := l.pending[e.Index]
		if !ok {
			continue // not waiting on this entry
		}
		delete(l.pending, e.Index)
		if e.Term != wait.term {
			close(wait.result)
			continue
		}
		if b.results == nil { // create once
			b.results = make(map[core.Index]chan<- []byte)
		}
		b.results[e.Index] = wait.result
	}

	// Never dropped: blocks only when the state machine is far behind.
	select {
	case l.applyc <- b:
	case <-ctx.Done():
	}
}

func (l *loop) onProposalResult(p *core.ProposalResult) {
	prop, ok := l.inflight[p.ID]
	if !ok {
		return
	}
	delete(l.inflight, p.ID)
	prop.accepted <- p
	if !p.Accepted {
		return // Execute returns NotLeaderError
	}
	l.pending[p.Index] = waiter{
		term:   p.Term,
		result: prop.result,
	}
}
