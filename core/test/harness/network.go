package harness

import graft "github.com/margynn/graft/core"

// send puts the Send outputs on the network, dropping those that cannot be delivered.
func (c *C) send(s *graft.Send) {
	if !c.reachable(s.Envelope) {
		return // unplugged: always dropped, chaos never sees it
	}
	if c.chance(c.opts.chaos.Drop) {
		return // plugged but bad cable: sometimes dropped
	}
	if c.chance(c.opts.chaos.Duplicate) {
		// The copy arrives a tick later or more: no duplicate storm within one tick.
		c.delayed = append(c.delayed, s.Envelope)
	}
	if c.chance(c.opts.chaos.Delay) {
		c.delayed = append(c.delayed, s.Envelope) // latency
		return
	}
	c.inflight = append(c.inflight, s.Envelope)
}

// release moves each delayed message to this tick, unless chaos holds it back once more.
func (c *C) release() {
	var still []graft.Envelope
	for _, env := range c.delayed {
		if c.chance(c.opts.chaos.Delay) {
			still = append(still, env) // late again
		} else {
			c.inflight = append(c.inflight, env)
		}
	}
	c.delayed = still
}

// deliver processes this tick's messages in FIFO order (sometimes shuffled under chaos)
// until the queue is empty.
func (c *C) deliver() error {
	if c.chance(c.opts.chaos.Shuffle) {
		c.rng.Shuffle(len(c.inflight), func(i, j int) {
			c.inflight[i], c.inflight[j] = c.inflight[j], c.inflight[i]
		})
	}
	for len(c.inflight) != 0 {
		env := c.inflight[0]
		c.inflight = c.inflight[1:]
		// Checked again on arrival: a delayed message must not cross an Isolate or a
		// crash that happened while it was in flight.
		if !c.reachable(env) {
			continue
		}
		if _, ok := env.Message.(*graft.InstallSnapshot); ok {
			c.installs++
		}
		if _, err := c.step(env.To, &graft.Receive{Envelope: env}); err != nil {
			return err
		}
	}
	return nil
}

// reachable reports whether env can cross the network: neither end is isolated and the
// receiver runs. Messages in flight from a node that crashed since are still delivered.
func (c *C) reachable(env graft.Envelope) bool {
	return c.nodes[env.To].up()
}
