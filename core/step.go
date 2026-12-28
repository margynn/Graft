package core

import "slices"

// step applies in and returns the outputs to perform (see Node.Step).
func (n *nodeState) step(in Input) []Output {
	// State before step is executed.
	preLeader, _ := n.role.(*leader)
	preTerm := n.persistent.currentTerm
	preVotedFor := n.persistent.votedFor
	preCommitted := n.volatile.commitIndex
	preSnapshot := n.persistent.log.snapshotIndex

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

	case *ReadIndex:
		out = n.onReadIndex(in)

	case *Snapshotted:
		out = n.onSnapshotted(in)

	case *Restored:
		out = n.onRestored(in)

	case *AddMember:
		out = n.onAddMember(in)

	case *RemoveMember:
		out = n.onRemoveMember(in)
	}

	n.advanceCommit() // single point: matchIndex or leader log may have changed

	// State after step is executed.
	postTerm := n.persistent.currentTerm
	postVotedFor := n.persistent.votedFor
	postCommitted := n.volatile.commitIndex
	postSnapshot := n.persistent.log.snapshotIndex
	entries := n.persistent.log.takeWritten()

	// Reject all pending reads if node stepped down.
	if preLeader != nil && n.role != preLeader {
		for _, r := range preLeader.pendingReads {
			out = append(out, &Result{
				ID:     r.id,
				Leader: n.lead,
				Term:   0,
				Index:  0,
			})
		}
	}

	// Apply committed config entries before Persist so the new Config is persisted first.
	var committed []Entry
	var configChanged bool
	if postCommitted > preCommitted {
		lo := max(preCommitted, n.persistent.log.snapshotIndex) // installed: applied by Restore
		committed = n.persistent.log.between(lo, postCommitted)
		for _, e := range committed {
			if c, ok := e.Content.(EntryConfig); ok {
				n.persistent.config = c.Config
				configChanged = true
			}
		}
	}

	// Persist emitted first. MUST be stable on storage before responding to RPCs (Figure 2).
	// Driver may rely on the order.
	if postTerm != preTerm ||
		postVotedFor != preVotedFor ||
		entries != nil ||
		postSnapshot != preSnapshot ||
		configChanged {
		out = slices.Insert(out, 0, Output(&Persist{
			Term:          n.persistent.currentTerm,
			VotedFor:      n.persistent.votedFor,
			SnapshotIndex: n.persistent.log.snapshotIndex,
			SnapshotTerm:  n.persistent.log.snapshotTerm,
			Config:        n.persistent.config,
			Entries:       entries,
		}))
	}

	// Last: the caller applies after persisting this Step (see Commit).
	if postCommitted > preCommitted {
		out = append(out, &Commit{
			Index:   postCommitted,
			Entries: committed,
		})
		// After Commit: a Snapshot covers what the caller applied, Commit included.
		out = append(out, n.maybeSnapshot()...)
	}
	return out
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
		if n.elapsed >= n.electionTimeout && n.members.voters.contains(n.id) {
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
	if !n.members.contains(env.From) &&
		env.Message.Type() != MsgAppendEntries &&
		env.Message.Type() != MsgInstallSnapshot {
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
	case *InstallSnapshot:
		return n.onInstallSnapshot(env.From, m)
	case *InstallSnapshotResponse:
		return n.onInstallSnapshotResponse(env.From, m)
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
