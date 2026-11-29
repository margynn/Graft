package graft

// Step applies in and returns the outputs to perform, in order, before the next Step.
func (n *nodeState) Step(in Input) []Output {
	before := n.hardState()

	var out []Output
	switch in := in.(type) {
	case *Tick:
		out = n.onTick()
	case *Receive:
		out = n.onReceive(in.Message)
	}

	// Persistent state must be stable before responding to RPCs (Figure 2): if currentTerm
	// or votedFor changed during this step, PersistState is emitted first, exactly once.
	if hs := n.hardState(); hs != before {
		out = append([]Output{&hs}, out...)
	}
	return out
}

// hardState returns the persistent fields the caller must save (the log excepted).
func (n *nodeState) hardState() PersistState {
	return PersistState{
		Term:     n.persistent.currentTerm,
		VotedFor: n.persistent.votedFor,
	}
}

// onTick advances logical time: leaders send a heartbeat every tick, others start an
// election when the randomized election timeout expires (§5.2).
func (n *nodeState) onTick() []Output {
	switch n.role.(type) {
	case *leader:
		return n.heartbeat()
	case *follower, *candidate:
		n.elapsed++
		if n.elapsed >= n.electionTimeout {
			return n.campaign()
		}
	}
	return nil
}

// onReceive dispatches a peer message. Any message with a higher term converts the node
// to follower first (§5.1).
func (n *nodeState) onReceive(msg Message) []Output {
	// Misrouted: not for us. Dropped like any lost message.
	if msg.To != n.id {
		return nil
	}

	// Higher term: step down. The leader, if any, is recorded by onAppendEntries.
	if t := msg.Payload.term(); t > n.persistent.currentTerm {
		n.becomeFollower(t, None)
	}

	switch m := msg.Payload.(type) {
	case *PreVote:
		return nil
	case *PreVoteResponse:
		return nil
	case *RequestVote:
		return n.onRequestVote(msg.From, m)
	case *RequestVoteResponse:
		return n.onRequestVoteResponse(msg.From, m)
	case *AppendEntries:
		return n.onAppendEntries(msg.From, m)
	case *AppendEntriesResponse:
		return nil // not implemented yet
	}
	return nil
}

func (n *nodeState) send(to NodeID, m Payload) *Send {
	return &Send{
		Message{
			From:    n.id,
			To:      to,
			Payload: m,
		},
	}
}
