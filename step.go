package graft

// step applies in and returns the outputs to perform (see Node.Step).
func (n *nodeState) step(in Input) []Output {
	before := n.hardState()
	committed := n.volatile.commitIndex

	var out []Output
	switch in := in.(type) {
	case *Tick:
		out = n.onTick()

	case *Receive:
		out = n.onReceive(in.Envelope)

	case *Propose:
		out = n.onPropose(in)

	case *TransferLeadership:
		out = n.onTransferLeadership(in.To)
	}

	// Persistent state must be stable before responding to RPCs (Figure 2): if currentTerm
	// or votedFor changed during this step, PersistState is emitted first, exactly once.
	if hs := n.hardState(); hs != before {
		out = append([]Output{&hs}, out...)
	}
	// Last: the caller applies after persisting this Step (see Commit).
	if n.volatile.commitIndex > committed {
		out = append(out, &Commit{
			Index:   n.volatile.commitIndex,
			Entries: n.persistent.log.between(committed, n.volatile.commitIndex),
		})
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

// onTick advances logical time: leaders send a heartbeat every tick; others start a
// pre-vote when the randomized election timeout expires (§5.2, thesis §9.6). A candidate
// that has not won in time polls again rather than bumping its term blindly.
func (n *nodeState) onTick() []Output {
	n.elapsed++
	switch r := n.role.(type) {
	case *leader:
		// Every ElectionTicks: the window followers use to give up on a silent leader.
		if n.elapsed >= ElectionTicks {
			n.checkQuorum(r)
		}
		// Prevent stuck transfer to block cluster
		if r.transferee != None {
			r.transferTicks++
			if r.transferTicks >= ElectionTicks {
				r.transferee, r.transferTicks = None, 0
			}
		}
		return n.heartbeat()

	case *follower, *preCandidate, *candidate:
		if n.elapsed >= n.electionTimeout {
			return n.preCampaign()
		}
	}
	return nil
}

// onReceive dispatches a peer message. Any message with a higher term converts the node
// to follower first (§5.1).
func (n *nodeState) onReceive(env Envelope) []Output {
	// Misrouted: not for us. Dropped like any lost message.
	if env.To != n.id {
		return nil
	}
	// Invalid Envelope
	if env.Message == nil || env.From == None {
		return nil
	}
	// Only configured peers may affect elections, replication, or the current term.
	if !n.peers.contains(env.From) {
		return nil
	}
	// Higher term: step down. The leader, if any, is recorded by onAppendEntries.
	if t := env.Message.term(); t > n.persistent.currentTerm {
		n.becomeFollower(t, None)
	}

	switch m := env.Message.(type) {
	case *PreVote:
		return n.onPreVote(env.From, m)
	case *PreVoteResponse:
		return n.onPreVoteResponse(env.From, m)
	case *RequestVote:
		return n.onRequestVote(env.From, m)
	case *RequestVoteResponse:
		return n.onRequestVoteResponse(env.From, m)
	case *AppendEntries:
		return n.onAppendEntries(env.From, m)
	case *AppendEntriesResponse:
		return n.onAppendEntriesResponse(env.From, m)
	case *TimeoutNow:
		return n.onTimeoutNow(env.From, m)
	default:
		return nil
	}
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
