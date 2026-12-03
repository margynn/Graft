package graft

import "slices"

// onPropose appends data to the log if we lead; otherwise it rejects with a leader hint
// (§8: clients are redirected to the leader). Empty data is always rejected: it is
// reserved for the no-op entry a new leader appends (see takeLead), so the state machine
// can tell the two apart.
func (n *nodeState) onPropose(p *Propose) []Output {
	l, ok := n.role.(*leader)
	// TODO: authorize emtpy data
	if !ok || len(p.Data) == 0 || l.transferee != None {
		res := &ProposalResult{
			ID:       p.ID,
			Accepted: false,
			Leader:   n.lead,
			Index:    0,
			Term:     0,
		}
		// Optimistically redirect to the transferee
		if ok && l.transferee != None {
			res.Leader = l.transferee
		}
		return []Output{res}
	}

	e := Entry{
		Data:  p.Data,
		Term:  n.persistent.currentTerm,
		Index: n.persistent.log.lastIndex() + 1,
	}
	n.persistent.log.appendEntries([]Entry{e})
	n.advanceCommit() // single-node cluster: commits right away
	result := []Output{
		&ProposalResult{
			ID:       p.ID,
			Accepted: true,
			Leader:   n.id,
			Index:    e.Index,
			Term:     e.Term,
		},
	}
	sends := n.heartbeat()
	return slices.Concat(result, sends)
}
