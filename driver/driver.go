package driver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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
	inbox    chan<- graft.Envelope
	applied  atomic.Uint64 // last applied index; written only by the applier
	log      *slog.Logger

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
		inbox:    inbox,
		applied:  atomic.Uint64{},
		log:      o.logger.With(slog.Uint64("node", uint64(id))),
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
				return send(ctx, transport, to, mailbox, o.sendTimeout, d.log)
			})
		},
	}
	a := &applier{machine: machine, applyc: applyc, applied: &d.applied}

	d.spawn(l.run)
	d.spawn(a.run)
	d.log.Info("driver started", slog.Uint64("applied", uint64(index)))
	return d, nil
}

// Propose appends data to the leader's log and returns its index. It is the application's
// entry point; the transport uses Deliver. The entry is not yet committed: use
// WaitApplied. Fails with *NotLeaderError on a node that does not lead.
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
			d.log.Error("driver stopped: fatal error", slog.Any("err", err))
			d.cancel(err)
		}
	})
}

// Deliver hands an inbound payload, sent by a peer's Transport.Send, to the node.
// It is the receiving side of the transport: call it from the transport only (e.g. its
// HTTP handler). Applications submit commands with Propose.
//
// Blocks while the inbox is full (backpressure to the sender). Returns an error if
// payload is invalid, ctx is done, or the driver is stopped; the message is then dropped
// (Raft resends).
//
// Security: a checksum rejects corrupted payloads, not forged ones. The transport must
// authenticate peers (e.g. mTLS, private network) before calling Deliver.
func (d *D) Deliver(ctx context.Context, payload []byte) error {
	env, err := decodeEnvelope(payload)
	if err != nil {
		d.log.Warn("invalid payload dropped", slog.Any("err", err))
		return fmt.Errorf("driver: deliver: %w", err)
	}
	select {
	case d.inbox <- env:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("driver: deliver: %w", ctx.Err())
	case <-d.ctx.Done():
		return ErrStopped
	}
}
