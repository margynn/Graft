package graft

import "slices"

// onPropose appends data to the log if we lead; otherwise it rejects with a leader hint
// (§8: clients are redirected to the leader). Empty data is always rejected: it is
// reserved for the no-op entry a new leader appends (see takeLead), so the state machine
// can tell the two apart.
func (n *nodeState) onPropose(p *Propose) []Output {
	l, ok := n.role.(*leader)
	if !ok || len(p.Data) == 0 {
		return []Output{
			&ProposalResult{
				Term:     0,
				Accepted: false,
				Leader:   n.lead,
				Transfer: false,
				Index:    0,
			},
		}
	}
	if l.transferee != None {
		return []Output{
			&ProposalResult{
				Term:     0,
				Accepted: false,
				Transfer: true,
				Leader:   n.lead,
				Index:    0,
			},
		}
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
			Accepted: true,
			Transfer: false,
			Index:    e.Index,
			Term:     e.Term,
			Leader:   n.id,
		},
	}
	sends := n.heartbeat()
	return slices.Concat(result, sends)
}
