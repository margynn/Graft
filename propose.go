package graft

import "slices"

// onPropose appends data to the log if we lead; otherwise it rejects with a leader hint
// (§8: clients are redirected to the leader).
func (n *nodeState) onPropose(p *Propose) []Output {
	_, ok := n.role.(*leader)
	if !ok {
		return []Output{
			&ProposalResult{
				Accepted: false,
				Leader:   n.lead,
			},
		}
	}
	e := Entry{
		Data:  p.Data,
		Term:  n.persistent.currentTerm,
		Index: n.persistent.log.lastIndex() + 1,
	}
	written := n.persistent.log.appendEntries([]Entry{e})
	n.advanceCommit() // single-node cluster: commits right away

	result := []Output{
		&ProposalResult{
			Accepted: true,
			Index:    e.Index,
			Term:     e.Term,
			Leader:   n.id,
		},
	}
	persist := n.persistEntries(written)
	sends := n.heartbeat()
	return slices.Concat(result, persist, sends) // order is important. Persistence before sends
}
