package graft

// Step applies in and returns the outputs to perform, in order, before the next Step.
func (n *nodeState) Step(in Input) []Output {
	before := n.hardState()

	var out []Output
	switch in := in.(type) {
	case *Tick:
		out = n.onTick()
	case *Receive:
		out = n.onReceive(in.Envelope)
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
func (n *nodeState) onReceive(e Envelope) []Output {
	// Higher term: step down. The leader, if any, is recorded by onAppendEntries.
	if t := e.Message.term(); t > n.persistent.currentTerm {
		n.becomeFollower(t, None)
	}

	switch m := e.Message.(type) {
	case *RequestVote:
		return n.onRequestVote(e.From, m)
	case *RequestVoteResponse:
		return n.onRequestVoteResponse(e.From, m)
	case *AppendEntries:
		return n.onAppendEntries(e.From, m)
	case *AppendEntriesResponse, *PreVote, *PreVoteResponse:
		return nil // not implemented yet
	}
	return nil
}

func (n *nodeState) send(to NodeID, m Message) *Send {
	return &Send{
		Envelope{
			From:    n.id,
			To:      to,
			Message: m,
		},
	}
}
