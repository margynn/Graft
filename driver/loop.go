package driver

import (
	"context"
	"time"

	"github.com/margynn/graft"
)

// loop is the only owner of the Node: Driver holds no reference to it, so nothing else
// can step it. It gets only what it uses.
type loop struct {
	node    *graft.Node
	journal *journal
	tick    time.Duration

	inbox    <-chan graft.Envelope
	proposec <-chan proposal
	applyc   chan<- []graft.Entry

	nextID   uint64
	inflight map[uint64]chan<- *graft.ProposalResult // proposal ID -> reply

	mailboxes map[graft.NodeID]chan<- graft.Envelope    // created on first send
	newSender func(graft.NodeID, <-chan graft.Envelope) // drains a new mailbox
}

func (l *loop) run(ctx context.Context) error {
	ticker := time.NewTicker(l.tick)
	defer ticker.Stop()

	for {
		var in graft.Input
		select {
		case <-ticker.C:
			in = &graft.Tick{}
		case env := <-l.inbox:
			in = &graft.Receive{Envelope: env}
		case p := <-l.proposec:
			l.nextID++
			l.inflight[l.nextID] = p.reply
			in = &graft.Propose{ID: l.nextID, Data: p.data}
		case <-ctx.Done():
			return nil
		}
		if err := l.step(ctx, in); err != nil {
			return err
		}
	}
}

// step steps the Node and performs its outputs. Only a journal error is returned (fatal).
func (l *loop) step(ctx context.Context, in graft.Input) error {
	for _, out := range l.node.Step(in) {
		switch o := out.(type) {
		case *graft.Persist:
			if err := l.journal.write(ctx, *o); err != nil {
				return err
			}

		case *graft.Commit:
			// Never dropped: blocks only when the state machine is far behind.
			select {
			case l.applyc <- o.Entries:
			case <-ctx.Done():
			}

		case *graft.Send:
			l.send(o.Envelope)

		case *graft.ProposalResult:
			if reply, ok := l.inflight[o.ID]; ok {
				reply <- o
				delete(l.inflight, o.ID)
			}
		}
	}
	return nil
}

// send queues env for its peer without blocking: a full mailbox drops it (Raft resends).
func (l *loop) send(env graft.Envelope) {
	mailbox, ok := l.mailboxes[env.To]
	if !ok {
		ch := make(chan graft.Envelope, mailboxSize)
		l.newSender(env.To, ch)
		l.mailboxes[env.To], mailbox = ch, ch
	}
	select {
	case mailbox <- env:
	default:
	}
}
