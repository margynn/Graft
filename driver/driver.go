package driver

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/margynn/graft"
)

// todo: bad design
type Storage interface {
	SaveState(ctx context.Context, state graft.PersistState) error
	SaveEntries(ctx context.Context, entries []graft.Entry) error
	Sync(ctx context.Context) error
	Load(ctx context.Context) (graft.PersistState, []graft.Entry, error)
}

// type Storage interface {
// 	Append(ctx context.Context, record []byte) error // add at the end
// 	Sync(ctx context.Context) error                  // make appended records durable
// 	Replay(ctx context.Context) ([][]byte, error)    // all records, in order (at startup)
// }

// Transport moves opaque bytes between nodes.
type Transport interface {
	// Send delivers payload to node to. May block until ctx's deadline.
	Send(ctx context.Context, to graft.NodeID, payload []byte) error
	// Receive blocks until a payload arrives or ctx is done.
	Receive(ctx context.Context) ([]byte, error)
}

// Codec specify the encoding of messages between nodes
type Codec interface {
	Encode(env graft.Envelope) []byte
	Decode(p []byte) (graft.Envelope, error)
}

type StateMachine interface {
	Apply(ctx context.Context, command []byte) (any, error)
}

type Driver struct {
	// IO.
	storage   Storage
	transport Transport
	codec     Codec
	machine   StateMachine

	// Core.
	node    *graft.Node
	applied graft.Index

	// Syncing.
	inbox     chan graft.Envelope
	mailboxes map[graft.NodeID]chan graft.Envelope

	// Lifecycle: ctx is cancelled on Stop or on a fatal error (its cause).
	ctx    context.Context
	cancel context.CancelCauseFunc
	wg     sync.WaitGroup
}

// todo: passer en option de New
const (
	TickInterval = 100 * time.Millisecond
	SendTimeout  = 3 * TickInterval
	InboxSize    = 512
	MailboxSize  = 4
)

var ErrReceivedStopped = errors.New("Receive stopped")

// New create a driver and start the node immediately.
// call driver.Close() to release resources.
func New(
	id graft.NodeID,
	storage Storage,
	transport Transport,
	machine StateMachine,
	codec Codec,
) (*Driver, error) {
	state, entries, err := storage.Load(context.Background())
	if err != nil {
		return nil, fmt.Errorf("storage load: %w", err)
	}
	node, err := graft.NewNode(
		id,
		[]graft.NodeID{},
		graft.WithHardState(state),
		graft.WithEntries(entries),
	)
	if err != nil {
		return nil, fmt.Errorf("node: %w", err)
	}

	ctx, cancel := context.WithCancelCause(context.Background())
	d := &Driver{
		storage:   storage,
		transport: transport,
		codec:     codec,
		machine:   machine,
		node:      node,
		inbox:     make(chan graft.Envelope, InboxSize),
		mailboxes: make(map[graft.NodeID]chan graft.Envelope),
		applied:   0,
		ctx:       ctx,
		cancel:    cancel,
	}

	d.spawn(d.run)
	d.spawn(d.receive)
	return d, nil
}

func (d *Driver) spawn(fn func(ctx context.Context) error) {
	d.wg.Go(func() {
		if err := fn(d.ctx); err != nil {
			d.cancel(err) // fatal: stops every goroutine, records why
		}
	})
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
		return err
	}
	return nil
}

func (d *Driver) run(ctx context.Context) error {
	ticker := time.NewTicker(TickInterval)
	defer ticker.Stop()

	for {
		var err error
		select {

		case <-ticker.C:
			err = d.step(ctx, &graft.Tick{})
		case env := <-d.inbox:
			err = d.step(ctx, &graft.Receive{Envelope: env})
		case <-ctx.Done():
			return nil // normal stop
		}

		if err != nil {
			return err
		}
	}
}

func (d *Driver) step(ctx context.Context, in graft.Input) error {
	outputs := d.node.Step(in)

	// Persist everything first, wherever it sits in outputs, then sync once.
	dirty := false
	for _, out := range outputs {
		switch o := out.(type) {
		case *graft.PersistState:
			if err := d.storage.SaveState(ctx, *o); err != nil {
				return err
			}
			dirty = true

		case *graft.PersistEntries:
			if err := d.storage.SaveEntries(ctx, o.Entries); err != nil {
				return err
			}
			dirty = true
		}
	}

	if dirty {
		if err := d.storage.Sync(ctx); err != nil {
			return err
		}
	}

	// Then the effects that depend on durability.
	for _, out := range outputs {
		switch o := out.(type) {
		case *graft.Commit:
			if err := d.apply(ctx, o.Entries); err != nil {
				return err
			}

		case *graft.Send:
			d.send(o.Envelope) // non-blocking; loss tolerated

			// 	case *graft.ProposalResult:
			// 		// store the propose find, it and respond
		}
	}

	return nil
}

// apply hands committed entries to the state machine, in order. An error is fatal: the
// entry is replayed after restart. No-ops (empty Data) are skipped.
func (d *Driver) apply(ctx context.Context, entries []graft.Entry) error {
	for _, e := range entries {
		if e.Index <= d.applied {
			continue // already applied
		}
		if len(e.Data) > 0 {
			if _, err := d.machine.Apply(ctx, e.Data); err != nil {
				return fmt.Errorf("apply %d: %w", e.Index, err)
			}
		}
		d.applied = e.Index
	}
	return nil
}

func (d *Driver) receive(ctx context.Context) error {
	for {
		payload, err := d.transport.Receive(ctx)
		if ctx.Err() != nil {
			return nil // normal stop.
		}
		if errors.Is(err, ErrReceivedStopped) {
			return err
		}
		if err != nil {
			time.Sleep(TickInterval) // prevent busy loop on broken transport.
			continue                 // transient: never fatal (log later).
		}
		env, err := d.codec.Decode(payload)
		if err != nil {
			continue // invalid payload: drop.
		}
		select {
		case d.inbox <- env: // blocks: backpressure to the transport.
		case <-ctx.Done():
			return nil
		}
	}
}

func (d *Driver) send(env graft.Envelope) {
	mailbox := d.mailbox(env.To)
	select {
	case mailbox <- env:
	default: // backpressure: drop the newest once chan is full
	}
}

func (d *Driver) mailbox(id graft.NodeID) chan graft.Envelope {
	if ch, ok := d.mailboxes[id]; ok {
		return ch
	}
	ch := make(chan graft.Envelope, MailboxSize)
	d.mailboxes[id] = ch

	d.spawn(func(ctx context.Context) error {
		for {
			select {
			case <-ctx.Done():
				return nil
			case env := <-ch:
				sctx, cancel := context.WithTimeout(ctx, SendTimeout)
				_ = d.transport.Send(sctx, id, d.codec.Encode(env)) // never fatal
				cancel()
			}
		}
	})
	return ch
}

func (d *Driver) Propose(ctx context.Context, data []byte) {
	//
}
