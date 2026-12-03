package driver

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/margynn/graft"
)

// Driver runs a graft.Node. It holds only the public API and the lifecycle: the Node
// lives in loop, the state machine in applier, the transport in receive and send.
type D struct {
	proposec chan<- proposal
	applied  atomic.Uint64 // last applied index; written only by the applier

	// ctx is cancelled on Stop or on a fatal error (its cause).
	ctx    context.Context
	cancel context.CancelCauseFunc
	wg     sync.WaitGroup
}

// proposal is a Propose call handed to the loop. reply is buffered: the loop never blocks.
type proposal struct {
	data  []byte
	reply chan *graft.ProposalResult
}

// New restores the node from storage and starts it. Call Stop to release resources.
func New(
	id graft.NodeID,
	peers []graft.NodeID,
	storage Storage,
	transport Transport,
	machine StateMachine,
	opts ...Option,
) (*D, error) {
	o := defaults()
	for _, opt := range opts {
		opt(&o)
	}

	ctx := context.Background()
	journal := newJournal(storage)
	state, err := journal.open(ctx)
	if err != nil {
		return nil, fmt.Errorf("storage load: %w", err)
	}
	index, err := machine.LastApplied(ctx)
	if err != nil {
		return nil, fmt.Errorf("machine last applied: %w", err)
	}
	// safety: remove id from peers
	if i := slices.Index(peers, id); i >= 0 {
		peers = slices.Delete(slices.Clone(peers), i, i+1)
	}
	node, err := graft.NewNode(
		id,
		peers,
		graft.WithState(state),
		// Applied implies committed: skips replaying the applied prefix and rejects a
		// machine ahead of the log.
		graft.WithCommitIndex(index),
	)
	if err != nil {
		return nil, fmt.Errorf("node: %w", err)
	}

	ctx, cancel := context.WithCancelCause(ctx)
	inbox := make(chan graft.Envelope, inboxSize)
	proposec := make(chan proposal)
	applyc := make(chan []graft.Entry, applySize)

	d := &D{
		proposec: proposec,
		applied:  atomic.Uint64{},
		ctx:      ctx,
		cancel:   cancel,
		wg:       sync.WaitGroup{},
	}
	d.applied.Store(uint64(index))

	l := &loop{
		node:      node,
		journal:   journal,
		tick:      o.tickInterval,
		inbox:     inbox,
		proposec:  proposec,
		applyc:    applyc,
		nextID:    0,
		inflight:  make(map[uint64]chan<- *graft.ProposalResult),
		mailboxes: make(map[graft.NodeID]chan<- graft.Envelope),
		newSender: func(to graft.NodeID, mailbox <-chan graft.Envelope) {
			d.spawn(func(ctx context.Context) error {
				return send(ctx, transport, to, mailbox, o.sendTimeout)
			})
		},
	}
	a := &applier{machine: machine, applyc: applyc, applied: &d.applied}

	d.spawn(l.run)
	d.spawn(a.run)
	d.spawn(func(ctx context.Context) error {
		return receive(ctx, transport, inbox, o.tickInterval)
	})
	return d, nil
}

// Propose appends data to the leader's log and returns its index. The entry is not yet
// committed: use WaitApplied. Fails with *NotLeaderError on a node that does not lead.
func (d *D) Propose(ctx context.Context, data []byte) (graft.Index, error) {
	p := proposal{data: data, reply: make(chan *graft.ProposalResult, 1)}
	select {
	case d.proposec <- p:
	case <-ctx.Done():
		return 0, fmt.Errorf("driver: propose: %w", ctx.Err())
	case <-d.ctx.Done():
		return 0, ErrStopped
	}

	select {
	case res := <-p.reply:
		if !res.Accepted {
			return 0, &NotLeaderError{Leader: res.Leader}
		}
		return res.Index, nil
	case <-d.ctx.Done():
		return 0, ErrStopped
	}
}

// WaitApplied blocks until index is applied to the state machine on this node.
func (d *D) WaitApplied(ctx context.Context, index graft.Index) error {
	t := time.NewTicker(time.Millisecond)
	defer t.Stop()
	for graft.Index(d.applied.Load()) < index {
		select {
		case <-t.C:
		case <-ctx.Done():
			return fmt.Errorf("driver: wait applied: %w", ctx.Err())
		case <-d.ctx.Done():
			return ErrStopped
		}
	}
	return nil
}

// Done is closed on Stop or a fatal error. Call Stop to wait for goroutines and get the
// cause.
func (d *D) Done() <-chan struct{} { return d.ctx.Done() }

// Stop cancels every goroutine and waits for them. Returns the fatal error, if any.
func (d *D) Stop() error {
	d.cancel(nil) // no-op if a fatal error already cancelled
	d.wg.Wait()
	if err := context.Cause(d.ctx); !errors.Is(err, context.Canceled) {
		return fmt.Errorf("driver: %w", err)
	}
	return nil
}

// spawn runs fn in a goroutine; an error is fatal and stops every goroutine.
func (d *D) spawn(fn func(ctx context.Context) error) {
	d.wg.Go(func() {
		if err := fn(d.ctx); err != nil {
			d.cancel(err)
		}
	})
}
