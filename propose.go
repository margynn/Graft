package graft

// onPropose appends data to the log if we lead; otherwise it rejects with a leader hint
// (§8: clients are redirected to the leader).
func (n *nodeState) onPropose(p *Propose) []Output {
	l, ok := n.role.(*leader)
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
	l.acknowledge(n.id, e.Index) // only if the leader counts itself via matchIndex
	n.advanceCommit()            // single-node cluster: commits right away
	sends := n.heartbeat()       // replicate now, without waiting for the next tick
	out := make([]Output, 0, 2+len(sends))
	out = append(out, n.persistEntries(written)...) // before the Sends (Figure 2)
	out = append(out, &ProposalResult{
		Accepted: true,
		Index:    e.Index,
		Term:     e.Term,
		Leader:   n.id,
	})
	return append(out, sends...)
}
