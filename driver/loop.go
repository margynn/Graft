package driver

import (
	"context"
	"slices"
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
		case env := <-l.inbox:
			in = &graft.Receive{Envelope: env}
		case p := <-l.proposec:
			in = l.propose(p)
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
			case env := <-l.inbox:
				batch = append(batch, &graft.Receive{Envelope: env})
			case p := <-l.proposec:
				batch = append(batch, l.propose(p))
			default:
				break drain
			}
		}

		if err := l.step(ctx, batch); err != nil {
			return err
		}
	}
}

// propose registers p's reply and returns its input.
func (l *loop) propose(p proposal) graft.Input {
	l.nextID++
	l.inflight[l.nextID] = p.reply
	return &graft.Propose{ID: l.nextID, Data: p.data}
}

// step steps the Node over inputs, makes their state durable with one write, then
// performs the other outputs. Nothing leaves the loop before the write: a Send or a
// result must never expose state that is not durable. Only a journal error is returned.
func (l *loop) step(ctx context.Context, inputs []graft.Input) error {
	var outputs []graft.Output
	var persist graft.Persist
	persisted := false
	for _, in := range inputs {
		for _, out := range l.node.Step(in) {
			if p, ok := out.(*graft.Persist); ok {
				mergePersist(&persist, *p)
				persisted = true
				continue
			}
			outputs = append(outputs, out)
		}
	}

	// persist once
	if persisted {
		if err := l.journal.write(ctx, persist); err != nil {
			return err
		}
	}

	for _, out := range outputs {
		switch o := out.(type) {
		case *graft.Persist:
			continue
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

// mergePersist folds p into acc, as if both were written in order: the last Term and
// VotedFor win, and p's entries replace acc's suffix from their first index on.
func mergePersist(acc *graft.Persist, p graft.Persist) {
	acc.Term, acc.VotedFor = p.Term, p.VotedFor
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
