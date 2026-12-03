package driver

import (
	"context"
	"time"

	"github.com/margynn/graft"
)

// loop is the only owner of the Node: driver holds no reference to it, so nothing else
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
			err = l.step(ctx, &graft.Propose{ID: l.nextID, Data: prop.data})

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
			if r, ok := l.inflight[o.ID]; ok {
				r <- o
				delete(l.inflight, o.ID)
			}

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
