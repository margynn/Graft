package driver

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/margynn/graft"
)

type driver struct {
	proposec chan<- proposal
	applied  func() graft.Index // read-only view of the applier's counter

	// Lifecycle: ctx is cancelled on Stop or on a fatal error (its cause).
	ctx    context.Context
	cancel context.CancelCauseFunc
	wg     sync.WaitGroup
}

// proposal is a Propose call handed to the loop.
type proposal struct {
	data  []byte
	reply chan *graft.ProposalResult
}

// New restores the node from storage and starts it. Call Stop to release resources.
func New(
	id graft.NodeID,
	storage Storage,
	transport Transport,
	machine StateMachine,
	opts ...Option,
) (*driver, error) {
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
	node, err := graft.NewNode(
		id,
		[]graft.NodeID{},
		graft.WithState(state),
		// Applied implies committed: skips replaying
		// the applied prefix and rejects a machine ahead of the log.
		graft.WithCommitIndex(index),
	)
	if err != nil {
		return nil, fmt.Errorf("node: %w", err)
	}

	o := options{
		tickInterval: 100 * time.Millisecond,
		sendTimeout:  150 * time.Millisecond,
		inboxSize:    512,
		mailboxSize:  4,
		applySize:    64,
	}
	for _, opt := range opts {
		opt(&o)
	}

	ctx, cancel := context.WithCancelCause(ctx)
	inbox := make(chan graft.Envelope, o.inboxSize)
	proposec := make(chan proposal)
	applyc := make(chan []graft.Entry, o.applySize)

	d := &driver{
		proposec: proposec,
		ctx:      ctx,
		cancel:   cancel,
	}
	l := &loop{
		node:        node,
		journal:     journal,
		tick:        o.tickInterval,
		inbox:       inbox,
		proposec:    proposec,
		applyc:      applyc,
		mailboxes:   make(map[graft.NodeID]chan graft.Envelope),
		mailboxSize: o.mailboxSize,
		newSender: func(id graft.NodeID, mailbox <-chan graft.Envelope) {
			d.spawn(func(ctx context.Context) error {
				return send(ctx, transport, id, mailbox, o.sendTimeout)
			})
		},
		nextID:   0,
		inflight: make(map[uint64]chan<- *graft.ProposalResult),
	}
	a := &applier{machine: machine, applyc: applyc}
	a.applied.Store(uint64(index))
	d.applied = func() graft.Index { return graft.Index(a.applied.Load()) }

	d.spawn(l.run)
	d.spawn(a.run)
	d.spawn(func(ctx context.Context) error {
		return receive(ctx, transport, inbox, o.tickInterval)
	})
	return d, nil
}

// Stop cancels every goroutine and waits for them. Returns the fatal error, if any.
func (d *driver) Stop() error {
	d.cancel(nil) // no-op if a fatal error already cancelled
	d.wg.Wait()
	return d.Err()
}

// Done is closed on Stop or a fatal error. Goroutines may still be running: Stop waits.
func (d *driver) Done() <-chan struct{} { return d.ctx.Done() }

// Err returns the fatal error that stopped the driver, or nil.
func (d *driver) Err() error {
	if err := context.Cause(d.ctx); !errors.Is(err, context.Canceled) {
		return fmt.Errorf("driver: %w", err)
	}
	return nil
}

func (d *driver) spawn(fn func(ctx context.Context) error) {
	d.wg.Go(func() {
		if err := fn(d.ctx); err != nil {
			d.cancel(err) // fatal: stops every goroutine, records why
		}
	})
}

// Propose submits a command to the cluster.
func (d *driver) Propose(ctx context.Context, data []byte) (graft.Index, error) {
	prop := proposal{
		data:  data,
		reply: make(chan *graft.ProposalResult, 1),
	}
	select {
	case d.proposec <- prop:
	case <-ctx.Done():
		return 0, ctx.Err()

	case <-d.ctx.Done():
		return 0, d.ctx.Err()
	}

	select {
	case res := <-prop.reply:
		if !res.Accepted {
			return 0, &NotLeaderError{Leader: res.Leader}
		}
		return res.Index, nil

	case <-d.ctx.Done():
		return 0, ErrStopped
	}
}

// WaitApplied blocks until index is applied on this node.
func (d *driver) WaitApplied(ctx context.Context, index graft.Index) error {
	t := time.NewTicker(time.Millisecond)
	defer t.Stop()
	for d.applied() < index {
		select {
		case <-t.C:
		case <-ctx.Done():
			return ctx.Err()
		case <-d.ctx.Done():
			return ErrStopped
		}
	}
	return nil
}
