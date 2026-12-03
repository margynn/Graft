package driver

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/margynn/graft"
)

// Design.
//
// The core (graft.Node) is pure and synchronous; the driver performs its I/O. One rule
// drives everything: the loop never waits on the network, only on its own durable I/O.
//
// Goroutines:
//   - run: the only owner of the Node. Steps ticks and inbound messages, then performs
//     the outputs: persist first (one Put), then send and commit.
//   - receive: reads the transport, decodes, feeds the inbox.
//   - applier: applies committed entries to the state machine, in commit order.
//   - one sender per peer: drains its mailbox into the transport, with a timeout.
//
// Backpressure, per boundary:
//   - ticks: a late tick is dropped by time.Ticker; logical time slows down.
//   - inbound: receive blocks on a full inbox, pushing back on the transport. Nothing lost.
//   - outbound: a full mailbox drops the newest message. Raft tolerates loss and reordering,
//     and resends every tick; a slow peer never slows the loop or other peers.
//   - commits: never dropped. The loop blocks only when the state machine is far behind.
//
// Storage: the Node's memory is the source of truth; storage is a write-only journal,
// read back only by New. Each persisting Step writes one immutable segment (seg/<n>);
// meta marks the first live one. Restart replays live segments in order; compaction
// moves meta forward and deletes what it no longer reaches.
//
// Restart: the state machine keeps its durable state; applied resumes at LastApplied,
// which also seeds the commit index (applied implies committed).
//
// Batching: one Step yields at most one durable write (one Put, none when nothing was
// persisted) and one batch of committed entries for the applier.
//
// Errors: storage and state machine errors are fatal (they stop every goroutine, Stop
// returns the cause). Transport and codec errors never are: the message is dropped.

// Storage is a durable key -> blob store. The driver owns every key and byte; the
// implementer only stores them.
//
// One rule: Put is atomic and durable. When it returns nil, a later Get (even after a
// crash) sees the new value; if it fails or crashes, Get sees the old value or the new
// one, never a mix.
type Storage interface {
	// Put replaces key's value.
	Put(ctx context.Context, key string, value []byte) error

	// Get returns key's value, or nil and no error if key is absent.
	Get(ctx context.Context, key string) ([]byte, error)

	// List returns every key starting with prefix, in any order.
	List(ctx context.Context, prefix string) ([]string, error)
}

// Transport moves opaque bytes between nodes.
type Transport interface {
	// Send delivers payload to node to. May block until ctx's deadline.
	Send(ctx context.Context, to graft.NodeID, payload []byte) error

	// Receive blocks until a payload arrives or ctx is done.
	Receive(ctx context.Context) ([]byte, error)
}

// StateMachine applies committed commands, in log order, on every node.
//
// Apply must be deterministic and persist index atomically with its effects. Business
// failures (key not found, CAS mismatch) belong in the result; a returned error is fatal
// and stops the node (the command is replayed after restart).
type StateMachine interface {
	// LastApplied returns the last index whose effects are durable, persisted atomically
	// with the state; 0 for an in-memory machine. It may lag (no-ops never reach Apply,
	// entries are replayed), never lead.
	LastApplied(ctx context.Context) (graft.Index, error)

	// Apply applies command at index and persists index atomically with the state.
	Apply(ctx context.Context, index graft.Index, command []byte) ([]byte, error)
}

// Driver runs a graft.Node: it performs storage, transport and state machine I/O.
//
// Driver is only the public API and the lifecycle: the Node lives in loop, the state
// machine in applier, the transport in the receive and send goroutines.
type Driver struct {
	applied  atomic.Uint64   // last applied index; written only by the applier
	proposec chan<- proposal // to the loop

	// Lifecycle: ctx is cancelled on Stop or on a fatal error (its cause).
	ctx    context.Context
	cancel context.CancelCauseFunc
	wg     sync.WaitGroup
}

// loop is the only owner of the Node: Driver holds no reference to it, so nothing else
// can step it. It also owns the per-peer mailboxes. It gets only what it uses.
type loop struct {
	tick    time.Duration
	node    *graft.Node
	applyc  chan<- []graft.Entry
	journal *journal

	inbox       <-chan graft.Envelope
	mailboxes   map[graft.NodeID]chan graft.Envelope
	mailboxSize int
	newSender   func(graft.NodeID, <-chan graft.Envelope) // starts the peer's sender

	proposec <-chan proposal
	nextID   uint64
	inflight map[uint64]chan<- *graft.ProposalResult
}

// applier is the only user of the state machine. It applies committed batches off the
// loop, so a slow state machine does not delay ticks.
type applier struct {
	machine StateMachine
	applyc  <-chan []graft.Entry
	applied *atomic.Uint64 // written only here; read by Driver.Applied
}

// proposal is a Propose call handed to the loop.
type proposal struct {
	data  []byte
	reply chan *graft.ProposalResult
}

// Option configures Driver.
type Option func(*options)

type options struct {
	tickInterval time.Duration
	sendTimeout  time.Duration
	inboxSize    int
	mailboxSize  int
	applySize    int
}

func WithTickInterval(tick time.Duration) Option {
	return func(o *options) { o.tickInterval = tick }
}

func WithSendTimeout(timeout time.Duration) Option {
	return func(o *options) { o.sendTimeout = timeout }
}

func WithInboxSize(s int) Option {
	return func(o *options) { o.inboxSize = s }
}

func WithMailboxSize(m int) Option {
	return func(o *options) { o.mailboxSize = m }
}

func WithApplySize(a int) Option {
	return func(o *options) { o.applySize = a }
}

// ErrReceiveStopped is returned by Transport.Receive when it will never deliver again.
// It is fatal: the driver stops. Any other Receive error is retried.
var ErrReceiveStopped = errors.New("transport: receive stopped")

type NotLeaderError struct {
	Leader graft.NodeID
}

func (e *NotLeaderError) Error() string {
	return fmt.Sprintf("not leader (leader %v)", e.Leader)
}

// New restores the node from storage and starts it. Call Stop to release resources.
func New(
	id graft.NodeID,
	storage Storage,
	transport Transport,
	machine StateMachine,
	opts ...Option,
) (*Driver, error) {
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

	d := &Driver{proposec: proposec, ctx: ctx, cancel: cancel}
	d.applied.Store(uint64(index))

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
	a := &applier{machine: machine, applyc: applyc, applied: &d.applied}

	d.spawn(l.run)
	d.spawn(a.run)
	d.spawn(func(ctx context.Context) error {
		return receive(ctx, transport, inbox, o.tickInterval)
	})
	return d, nil
}

// Stop cancels every goroutine and waits for them. Returns the fatal error, if any.
func (d *Driver) Stop() error {
	d.cancel(nil) // no-op if a fatal error already cancelled
	d.wg.Wait()
	return d.Err()
}

// Done is closed on Stop or a fatal error. Goroutines may still be running: Stop waits.
func (d *Driver) Done() <-chan struct{} { return d.ctx.Done() }

// Err returns the fatal error that stopped the driver, or nil.
func (d *Driver) Err() error {
	if err := context.Cause(d.ctx); !errors.Is(err, context.Canceled) {
		return fmt.Errorf("driver: %w", err)
	}
	return nil
}

// Applied returns the index of the last entry applied to the state machine.
func (d *Driver) Applied() graft.Index { return graft.Index(d.applied.Load()) }

func (d *Driver) spawn(fn func(ctx context.Context) error) {
	d.wg.Go(func() {
		if err := fn(d.ctx); err != nil {
			d.cancel(err) // fatal: stops every goroutine, records why
		}
	})
}

func (l *loop) run(ctx context.Context) error {
	ticker := time.NewTicker(l.tick)
	defer ticker.Stop()

	for {
		var err error
		select {
		case <-ticker.C:
			err = l.step(ctx, &graft.Tick{})

		case env := <-l.inbox:
			err = l.step(ctx, &graft.Receive{Envelope: env})

		case prop := <-l.proposec:
			l.nextID++
			l.inflight[l.nextID] = prop.reply
			err = l.step(ctx, &graft.Propose{Data: prop.data})

		case <-ctx.Done():
			return nil // normal stop
		}

		if err != nil {
			return err
		}
	}
}

func (l *loop) step(ctx context.Context, in graft.Input) error {
	outputs := l.node.Step(in)

	for _, out := range outputs {
		switch o := out.(type) {
		case *graft.Persist:
			if err := l.journal.write(ctx, *o); err != nil {
				return err // always fatal
			}

		case *graft.Commit:
			l.commit(ctx, o.Entries)

		case *graft.Send:
			l.send(o.Envelope) // non-blocking; loss tolerated

		case *graft.ProposalResult:
			l.inflight[o.ID] <- o
			delete(l.inflight, o.ID)

		default:
			continue
		}
	}

	return nil
}

// commit queues a committed batch for the applier. Blocks only when the state machine is
// far behind: a commit is never dropped. Gives up on stop (replayed after restart).
func (l *loop) commit(ctx context.Context, entries []graft.Entry) {
	select {
	case l.applyc <- entries:
	case <-ctx.Done():
	}
}

// applier applies committed batches off the loop, so a slow state machine does not
// delay ticks. Single goroutine: batches are applied in commit order.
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
			if _, err := a.machine.Apply(ctx, e.Index, e.Data); err != nil {
				return fmt.Errorf("apply %d: %w", e.Index, err)
			}
		}
		a.applied.Store(uint64(e.Index))
	}
	return nil
}

// receive reads the transport, decodes and feeds inbox. retry paces a failing transport.
func receive(ctx context.Context, t Transport, inbox chan<- graft.Envelope, retry time.Duration) error {
	for {
		payload, err := t.Receive(ctx)
		if ctx.Err() != nil {
			return nil //nolint:nilerr // normal stop.
		}
		if errors.Is(err, ErrReceiveStopped) {
			return err
		}
		if err != nil {
			// prevent busy loop on broken transport.
			select {
			case <-time.After(retry):
			case <-ctx.Done():
				return nil
			}
			continue // transient: never fatal (log later).
		}
		env, err := decodeEnvelope(payload)
		if err != nil {
			continue // invalid payload: drop.
		}
		select {
		case inbox <- env: // blocks: backpressure to the transport.
		case <-ctx.Done():
			return nil
		}
	}
}

func (l *loop) send(env graft.Envelope) {
	mailbox := l.mailbox(env.To)
	select {
	case mailbox <- env:
	default: // backpressure: drop the newest once chan is full
	}
}

func (l *loop) mailbox(id graft.NodeID) chan graft.Envelope {
	if ch, ok := l.mailboxes[id]; ok {
		return ch
	}
	ch := make(chan graft.Envelope, l.mailboxSize)
	l.mailboxes[id] = ch
	l.newSender(id, ch)
	return ch
}

// send drains one peer's mailbox into the transport, each Send bounded by timeout.
func send(
	ctx context.Context,
	t Transport,
	to graft.NodeID,
	mailbox <-chan graft.Envelope,
	timeout time.Duration,
) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case env := <-mailbox:
			sctx, cancel := context.WithTimeout(ctx, timeout)
			_ = t.Send(sctx, to, encodeEnvelope(env))
			cancel()
		}
	}
}

type Result struct {
	Index graft.Index
	Data  []byte
}

// Propose submits a command to the cluster.
// send through the loop, register a waiter on the result's (Index, Term),
// resolve it from the applier with the state machine result, fail it if the entry is
// overwritten or leadership is lost.
func (d *Driver) Propose(ctx context.Context, data []byte) (*Result, error) {
	prop := proposal{
		data:  data,
		reply: make(chan *graft.ProposalResult),
	}
	select {
	case d.proposec <- prop:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	res := <-prop.reply
	if !res.Accepted {
		return nil, &NotLeaderError{Leader: res.Leader}
	}
	return &Result{
		Index: res.Index,
		Data:  nil,
	}, nil
}
