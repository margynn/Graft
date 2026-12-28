package driver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/margynn/graft/core"
	"github.com/margynn/graft/driver/codec"
)

// Driver runs a core.Node. It holds only the public API and the lifecycle: the Node
// lives in loop, the state machine in applier, the transport in receive and send.
type D struct {
	reqc     chan<- core.Input
	proposec chan<- proposal
	gate     *appliedGate
	status   *atomic.Pointer[core.Status] // published by the loop
	log      *slog.Logger
	cmdID    atomic.Uint64

	// ctx is cancelled on Stop or on a fatal error (its cause).
	ctx    context.Context
	cancel context.CancelCauseFunc
	wg     sync.WaitGroup
}

// proposal is a Propose call: the command and where to answer. Never mutated.
type proposal struct {
	id       uint64
	input    core.Input
	accepted chan *core.Result // answered by the loop
	result   chan []byte       // answered by the applier; closed if lost
}

// Proposal is an accepted command returned by Propose. Call Wait at most once to
// observe its outcome.
type Proposal struct {
	d      *D
	index  core.Index
	result <-chan []byte
}

// Index is the log index assigned to the proposal.
func (p *Proposal) Index() core.Index { return p.index }

// Wait blocks until the proposal is applied to the state machine or lost.
// Calling Wait more than once blocks forever.
func (p *Proposal) Wait(ctx context.Context) ([]byte, error) {
	select { // applied or lost
	case data, ok := <-p.result:
		if !ok {
			return nil, ErrProposalLost
		}
		return data, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("driver: wait: %w", ctx.Err())
	case <-p.d.ctx.Done():
		return nil, p.d.stopErr()
	}
}

// New restores the node from storage and starts it. Call Stop to release resources.
func New(
	id core.NodeID,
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
	if journal.next == 0 && o.bootstrap {
		state.Config = core.Config{Voters: []core.NodeID{id}, Learners: nil}
	}
	index, err := machine.LastApplied(ctx)
	if err != nil {
		return nil, fmt.Errorf("machine last applied: %w", err)
	}
	if index < state.SnapshotIndex { // log compacted past the machine: restore it first
		if o.snapshotter == nil {
			return nil, fmt.Errorf("snapshot %d in storage but no Snapshotter", state.SnapshotIndex)
		}
		if err := o.snapshotter.Restore(ctx, core.None, state.SnapshotIndex); err != nil {
			return nil, fmt.Errorf("restore %d: %w", state.SnapshotIndex, err)
		}
		index = state.SnapshotIndex
	}

	nodeOpts := []core.Option{
		core.WithState(&state),
		core.WithAppliedIndex(index),
	}
	if o.snapshotter != nil { // without one, the core never asks for a Snapshot
		nodeOpts = append(nodeOpts, core.WithSnapshotThreshold(o.snapshotThreshold))
	}
	node, err := core.NewNode(id, nodeOpts...)
	if err != nil {
		return nil, fmt.Errorf("node: %w", err)
	}

	ctx, cancel := context.WithCancelCause(ctx)
	proposec := make(chan proposal, inboxSize)
	reqc := make(chan core.Input, inboxSize)
	applyc := make(chan commitBatch, applySize)

	// Applier channels. The core has at most one Snapshot and one Restore in flight, so
	// with these capacities neither the loop nor the applier ever blocks on them.
	requests := make(chan core.Output, 2) // loop -> applier: Snapshot, Restore
	replies := make(chan core.Input, 2)   // applier -> loop: Snapshotted, Restored

	status := &atomic.Pointer[core.Status]{}
	initial := node.Status()
	status.Store(&initial)

	gate := &appliedGate{
		mu:      sync.Mutex{},
		applied: index,
		ch:      make(chan struct{}),
	}

	d := &D{
		reqc:     reqc,
		proposec: proposec,
		status:   status,
		gate:     gate,
		log:      o.logger.With(slog.Uint64("node", uint64(id))),
		ctx:      ctx,
		cancel:   cancel,
		wg:       sync.WaitGroup{},
		cmdID:    atomic.Uint64{},
	}

	l := &loop{
		node:     node,
		journal:  journal,
		status:   status,
		tick:     o.tickInterval,
		reqc:     reqc,
		proposec: proposec,
		applyc:   applyc,
		requests: requests,
		replies:  replies,
		inflight: make(map[uint64]proposal),
		pending:  make(map[core.Index]waiter),
		sender: sender{
			transport: transport,
			timeout:   o.sendTimeout,
			log:       d.log,
		},
		sending: make(map[core.NodeID]chan struct{}),
		spawn:   d.spawn,
	}
	a := &applier{
		machine:     machine,
		snapshotter: o.snapshotter,
		applyc:      applyc,
		applied:     index,
		gate:        gate,
		requests:    requests,
		replies:     replies,
		log:         d.log,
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

// stopErr is the error of a call interrupted by the driver stopping: the fatal error,
// or ErrStopped.
func (d *D) stopErr() error {
	if err := context.Cause(d.ctx); !errors.Is(err, context.Canceled) {
		return fmt.Errorf("driver: %w", err)
	}
	return ErrStopped
}

// Status returns the node's last durable state. It never blocks and may lag the node by
// one step. Leader is the node's local view: a partitioned leader may still report itself.
func (d *D) Status() core.Status { return *d.status.Load() }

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
	f, err := codec.DecodeFrame(payload)
	if err != nil {
		d.log.Warn("invalid payload dropped", slog.Any("err", err))
		return fmt.Errorf("driver: deliver: %w", err)
	}
	if f, ok := f.(*codec.Envelope); ok {
		return d.submit(ctx, "deliver", &core.Receive{Envelope: f.Envelope})
	}
	return nil
}

// submit queues in for the loop, unless ctx or the driver is done. op names the caller
// in the error.
func (d *D) submit(ctx context.Context, op string, in core.Input) error {
	select {
	case d.reqc <- in:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("driver: %s: %w", op, ctx.Err())
	case <-d.ctx.Done():
		return d.stopErr()
	}
}

// WaitApplied blocks until the state machine has applied at least index.
func (d *D) WaitApplied(ctx context.Context, index core.Index) error {
	for {
		d.gate.mu.Lock()
		if d.gate.applied >= index {
			d.gate.mu.Unlock()
			return nil
		}
		ch := d.gate.ch
		d.gate.mu.Unlock()

		select {
		case <-ch:
			continue
		case <-ctx.Done():
			return fmt.Errorf("driver: wait applied: %w", ctx.Err())
		case <-d.ctx.Done():
			return d.stopErr()
		}
	}
}

// Transfer asks the node, if leader, to hand leadership to to. It returns once the
// request is queued, not when the transfer completes: watch Status for the outcome.
func (d *D) Transfer(ctx context.Context, to core.NodeID) error {
	return d.submit(ctx, "transfer", &core.TransferLeadership{To: to})
}

// Propose submits command to the leader and returns once it is appended to the log.
// Call Wait on the returned Proposal to wait for it to be applied.
func (d *D) Propose(ctx context.Context, command []byte) (*Proposal, error) {
	id := d.cmdID.Add(1)
	return d.propose(ctx, id, "propose", &core.Propose{ID: id, Data: command})
}

func (d *D) AddMember(ctx context.Context, node core.NodeID) (*Proposal, error) {
	id := d.cmdID.Add(1)
	return d.propose(ctx, id, "add member", &core.AddMember{ID: id, Node: node})
}

func (d *D) RemoveMember(ctx context.Context, node core.NodeID) (*Proposal, error) {
	id := d.cmdID.Add(1)
	return d.propose(ctx, id, "remove member", &core.RemoveMember{ID: id, Node: node})
}

// ReadIndex confirms leadership with a quorum and waits until the state machine
// has applied up to the read index. After it returns nil, local reads are linearizable.
func (d *D) ReadIndex(ctx context.Context) error {
	id := d.cmdID.Add(1)
	res, err := d.request(ctx, id, "read index", &core.ReadIndex{ID: id}, nil)
	if err != nil {
		return err
	}
	return d.WaitApplied(ctx, res.Index)
}

func (d *D) propose(
	ctx context.Context,
	id uint64,
	op string,
	in core.Input,
) (*Proposal, error) {
	result := make(chan []byte, 1)
	res, err := d.request(ctx, id, op, in, result)
	if err != nil {
		return nil, err
	}
	return &Proposal{
		d:      d,
		index:  res.Index,
		result: result,
	}, nil
}

func (d *D) request(
	ctx context.Context,
	id uint64,
	op string,
	in core.Input,
	result chan []byte,
) (*core.Result, error) {
	p := proposal{
		id:       id,
		input:    in,
		accepted: make(chan *core.Result, 1),
		result:   result,
	}
	select {
	case d.proposec <- p:
	case <-ctx.Done():
		return nil, fmt.Errorf("driver: %s: %w", op, ctx.Err())
	case <-d.ctx.Done():
		return nil, d.stopErr()
	}

	select {
	case res := <-p.accepted:
		if !res.Accepted() {
			return nil, &NotLeaderError{Leader: res.Leader}
		}
		return res, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("driver: %s: %w", op, ctx.Err())
	case <-d.ctx.Done():
		return nil, d.stopErr()
	}
}
