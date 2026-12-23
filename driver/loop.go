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

	reqc       <-chan core.Input
	proposec   <-chan proposal
	restorec   chan<- core.Restore
	applyc     chan<- commitBatch
	compaction compaction

	nextID   uint64
	inflight map[uint64]proposal   // waiting for ProposalResult, by ID
	pending  map[core.Index]waiter // accepted, waiting for Commit, by index

	sender  sender
	sending map[core.NodeID]chan struct{}     // per-peer semaphore, created on first send
	spawn   func(func(context.Context) error) // the driver's: tracked by its WaitGroup
}

type compaction struct {
	enabled   bool
	running   bool
	threshold uint64
	ready     <-chan core.Index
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
		case idx := <-l.compaction.ready:
			l.compaction.running = false
			if idx == 0 {
				continue
			}
			in = &core.Compact{Index: idx}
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
	return &core.Propose{ID: l.nextID, Data: p.data}
}

// step steps the Node over inputs, makes the resulting state durable with one write,
// then performs the outputs. Nothing leaves the loop before the write (Figure 2).
func (l *loop) step(ctx context.Context, inputs []core.Input) error {
	out := l.collect(inputs)
	if out.persist != nil {
		if err := l.journal.write(ctx, *out.persist); err != nil {
			return err
		}
	}
	l.publishStatus()
	for _, s := range out.sends {
		l.onSend(s.Envelope)
	}
	for _, r := range out.results {
		l.onProposalResult(r)
	}
	if out.restore != nil {
		l.restorec <- *out.restore // capacity 1: never blocks
	}
	for _, c := range out.commits {
		l.onCommit(ctx, c.Entries)
	}
	return nil
}

// stepOutputs is a batch's outputs, sorted by kind and in emission order.
type stepOutputs struct {
	persist *core.Persist // merged: one write per batch
	sends   []*core.Send
	results []*core.ProposalResult
	commits []*core.Commit
	restore *core.Restore // at most one: the core restores one snapshot at a time
}

// collect steps every input and sorts the outputs.
func (l *loop) collect(inputs []core.Input) stepOutputs {
	var out stepOutputs
	for _, in := range inputs {
		for _, o := range l.node.Step(in) {
			switch o := o.(type) {
			case *core.Persist:
				out.persist = &core.Persist{}
				mergePersist(out.persist, *o)
			case *core.Send:
				out.sends = append(out.sends, o)
			case *core.ProposalResult:
				out.results = append(out.results, o)
			case *core.Commit:
				out.commits = append(out.commits, o)
			case *core.Restore:
				out.restore = o
			}
		}
	}
	return out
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
	createSnapshot := false
	if l.compaction.enabled &&
		!l.compaction.running &&
		l.status.Load().LogBytes > l.compaction.threshold {
		l.compaction.running = true
		createSnapshot = true
	}
	b := commitBatch{
		entries:  entries,
		snapshot: createSnapshot,
		results:  nil,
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
