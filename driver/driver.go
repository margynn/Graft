package driver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/margynn/graft"
)

// Driver runs a graft.Node. It holds only the public API and the lifecycle: the Node
// lives in loop, the state machine in applier, the transport in receive and send.
type D struct {
	reqc     chan<- graft.Input
	proposec chan<- proposal
	status   *atomic.Pointer[graft.Status] // published by the loop
	log      *slog.Logger

	// ctx is cancelled on Stop or on a fatal error (its cause).
	ctx    context.Context
	cancel context.CancelCauseFunc
	wg     sync.WaitGroup
}

// proposal is an Execute call: the command and where to answer. Never mutated.
type proposal struct {
	data     []byte
	accepted chan *graft.ProposalResult // answered by the loop
	result   chan []byte                // answered by the applier; closed if lost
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
		graft.WithAppliedIndex(index),
	)
	if err != nil {
		return nil, fmt.Errorf("node: %w", err)
	}

	ctx, cancel := context.WithCancelCause(ctx)
	proposec := make(chan proposal, inboxSize)
	reqc := make(chan graft.Input, inboxSize)
	applyc := make(chan commitBatch, applySize)
	status := &atomic.Pointer[graft.Status]{}
	initial := node.Status()
	status.Store(&initial)

	d := &D{
		reqc:     reqc,
		proposec: proposec,
		status:   status,
		log:      o.logger.With(slog.Uint64("node", uint64(id))),
		ctx:      ctx,
		cancel:   cancel,
		wg:       sync.WaitGroup{},
	}

	l := &loop{
		node:      node,
		journal:   journal,
		status:    status,
		tick:      o.tickInterval,
		reqc:      reqc,
		proposec:  proposec,
		applyc:    applyc,
		nextID:    0,
		inflight:  make(map[uint64]proposal),
		pending:   make(map[graft.Index]waiter),
		mailboxes: make(map[graft.NodeID]chan<- graft.Envelope),
		newSender: func(to graft.NodeID, mailbox <-chan graft.Envelope) {
			d.spawn(func(ctx context.Context) error {
				return send(ctx, transport, to, mailbox, o.sendTimeout, d.log)
			})
		},
	}
	a := &applier{
		machine: machine,
		applyc:  applyc,
		applied: index,
	}

	d.spawn(l.run)
	d.spawn(a.run)
	d.log.Info("driver started", slog.Uint64("applied", uint64(index)))
	return d, nil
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

// Status returns the node's last durable state. It never blocks and may lag the node by
// one step. Leader is the node's local view: a partitioned leader may still report itself.
func (d *D) Status() graft.Status { return *d.status.Load() }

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

// Deliver hands an inbound payload, sent by a peer's Transport.Send, to the node.
// It is the receiving side of the transport: call it from the transport only (e.g. its
// HTTP handler). Applications submit commands with Execute.
//
// Blocks while the inbox is full (backpressure to the sender). Returns an error if
// payload is invalid, ctx is done, or the driver is stopped; the message is then dropped
// (Raft resends).
//
// Security: a checksum rejects corrupted payloads, not forged ones. The transport must
// authenticate peers (e.g. mTLS, private network) before calling Deliver.
func (d *D) Deliver(ctx context.Context, payload []byte) error {
	env, err := DecodeEnvelope(payload)
	if err != nil {
		d.log.Warn("invalid payload dropped", slog.Any("err", err))
		return fmt.Errorf("driver: deliver: %w", err)
	}
	input := &graft.Receive{Envelope: env}
	select {
	case d.reqc <- input:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("driver: deliver: %w", ctx.Err())
	case <-d.ctx.Done():
		return ErrStopped
	}
}

// Execute replicates command, applies it to the state machine and returns its result.
// Business failures are part of the result. Errors:
//   - *NotLeaderError, ErrProposalLost: never applied, safe to retry.
//   - any other error (ctx, stop, fatal): outcome unknown, command may be applied.
func (d *D) Execute(ctx context.Context, command []byte) ([]byte, error) {
	stopped := func() error {
		if err := context.Cause(d.ctx); !errors.Is(err, context.Canceled) {
			return fmt.Errorf("driver: %w", err) // fatal error
		}
		return ErrStopped
	}

	p := proposal{
		data:     command,
		accepted: make(chan *graft.ProposalResult, 1),
		result:   make(chan []byte, 1),
	}

	select { // submit
	case d.proposec <- p:
	case <-ctx.Done():
		return nil, fmt.Errorf("driver: execute: %w", ctx.Err())
	case <-d.ctx.Done():
		return nil, stopped()
	}

	select { // accepted or redirected
	case res := <-p.accepted:
		if !res.Accepted {
			return nil, &NotLeaderError{Leader: res.Leader}
		}
	case <-ctx.Done():
		return nil, fmt.Errorf("driver: execute: %w", ctx.Err())
	case <-d.ctx.Done():
		return nil, stopped()
	}

	select { // applied or lost
	case data, ok := <-p.result:
		if !ok {
			return nil, ErrProposalLost
		}
		return data, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("driver: execute: %w", ctx.Err())
	case <-d.ctx.Done():
		return nil, stopped()
	}
}

func (d *D) Transfer(ctx context.Context, to graft.NodeID) error {
	stopped := func() error {
		if err := context.Cause(d.ctx); !errors.Is(err, context.Canceled) {
			return fmt.Errorf("driver: %w", err) // fatal error
		}
		return ErrStopped
	}
	transfer := &graft.TransferLeadership{To: to}
	select {
	case d.reqc <- transfer:
	case <-ctx.Done():
		return fmt.Errorf("driver: execute: %w", ctx.Err())
	case <-d.ctx.Done():
		return stopped()
	}
	return nil
}
