package driver

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	graft "github.com/margynn/graft/core"
)

// loop is the only owner of the Node: Driver holds no reference to it, so nothing else
// can step it. It gets only what it uses.
type loop struct {
	node    *graft.Node
	journal *journal
	status  *atomic.Pointer[graft.Status] // read by D.Status
	tick    time.Duration

	reqc       <-chan graft.Input
	proposec   <-chan proposal
	applyc     chan<- commitBatch
	compaction compaction

	nextID   uint64
	inflight map[uint64]proposal    // waiting for ProposalResult, by ID
	pending  map[graft.Index]waiter // accepted, waiting for Commit, by index

	sender  sender
	sending map[graft.NodeID]chan struct{}    // per-peer semaphore, created on first send
	spawn   func(func(context.Context) error) // the driver's: tracked by its WaitGroup
}

type compaction struct {
	threshold uint64
	running   bool
	ready     chan *Snapshot
	current   *Snapshot
}

type waiter struct {
	term   graft.Term
	result chan<- []byte
}

const maxBatchSize = 256

func (l *loop) run(ctx context.Context) error {
	ticker := time.NewTicker(l.tick)
	defer ticker.Stop()

	batch := make([]graft.Input, 0, maxBatchSize)
	for {
		// Block for the first input: an empty loop would spin.
		var in graft.Input
		select {
		case <-ticker.C:
			in = &graft.Tick{}
		case req := <-l.reqc:
			in = req
		case p := <-l.proposec:
			in = l.propose(p)
		case snap := <-l.compaction.ready:
			l.compaction.current = snap
			in = &graft.Compact{Index: snap.Index}
		case <-ctx.Done():
			return nil
		}
		batch = append(batch[:0], in)

		// Then take what queued up meanwhile, without waiting.
	drain:
		for len(batch) < maxBatchSize {
			select {
			case <-ticker.C:
				batch = append(batch, &graft.Tick{})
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

		if _, ok := in.(*graft.Compact); ok {
			l.compaction.running = false
		}
	}
}

// propose registers p's reply and returns its input.
func (l *loop) propose(p proposal) graft.Input {
	l.nextID++
	l.inflight[l.nextID] = p
	return &graft.Propose{ID: l.nextID, Data: p.data}
}

// step steps the Node over inputs, makes their state durable with one write, then
// performs the other outputs. Nothing leaves the loop before the write: a Send or a
// result must never expose state that is not durable. Only a journal error is returned.
func (l *loop) step(ctx context.Context, inputs []graft.Input) error {
	var (
		persist   graft.Persist
		persisted bool
		outputs   []graft.Output // Send, ProposalResult
		commits   []*graft.Commit
	)
	for _, in := range inputs {
		for _, out := range l.node.Step(in) {
			switch o := out.(type) {
			case *graft.Persist:
				mergePersist(&persist, *o)
				persisted = true
			case *graft.Commit:
				commits = append(commits, o)
			default:
				outputs = append(outputs, o)
			}
		}
	}

	// persist once & trigger compaction
	if persisted {
		if err := l.journal.write(ctx, persist); err != nil {
			return err
		}
		if !l.compaction.running && l.node.Status().LogBytes > l.compaction.threshold {
			l.compaction.running = true
			l.spawn(l.snapshot) // trigger snapshot asynchronously
		}
	}

	// publish status once durable, only if it changed
	if s := l.node.Status(); s != *l.status.Load() {
		l.status.Store(&s)
	}

	// send and proposal results
	for _, out := range outputs {
		switch o := out.(type) {
		case *graft.Send:
			l.onSend(o.Envelope)
		case *graft.ProposalResult:
			l.onProposalResult(o)
		default:
			continue
		}
	}

	// commit last
	for _, c := range commits {
		l.onCommit(ctx, c.Entries)
	}

	return nil
}

// mergePersist folds p into acc, as if both were written in order: the last Term and
// VotedFor win, and p's entries replace acc's suffix from their first index on.
func mergePersist(acc *graft.Persist, p graft.Persist) {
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
func (l *loop) onSend(env graft.Envelope) {
	sem, ok := l.sending[env.To]
	if !ok {
		sem = make(chan struct{}, maxInflight)
		l.sending[env.To] = sem
	}

	snap := l.compaction.current

	select {
	case sem <- struct{}{}:
		l.spawn(func(ctx context.Context) error {
			defer func() { <-sem }()
			l.sender.deliver(ctx, env, snap)
			return nil
		})
	default: // peer saturated: drop, Raft resends
	}
}

func (l *loop) onCommit(ctx context.Context, entries []graft.Entry) {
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
			b.results = make(map[graft.Index]chan<- []byte)
		}
		b.results[e.Index] = wait.result
	}
	// Never dropped: blocks only when the state machine is far behind.
	select {
	case l.applyc <- b:
	case <-ctx.Done():
	}
}

func (l *loop) onProposalResult(p *graft.ProposalResult) {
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

func (l *loop) snapshot(ctx context.Context) error {
	snapshot, err := l.sender.snapshotter.Snapshot(ctx)
	if err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}
	select {
	case l.compaction.ready <- snapshot:
		return nil
	case <-ctx.Done():
		return nil
	}
}
