package core

import "slices"

// onPropose appends data to the log if we lead; otherwise it rejects with a leader hint
// (§8: clients are redirected to the leader).
func (n *nodeState) onPropose(p *Propose) []Output {
	_, rejection := n.checkLeader(p.ID)
	if rejection != nil {
		return []Output{rejection}
	}
	if uint64(len(p.Data)) > n.maxBytePerMsg {
		return []Output{
			&ProposalResult{
				ID:       p.ID,
				Accepted: false,
				Leader:   n.lead,
				Index:    0,
				Term:     0,
			},
		}
	}
	e := Entry{
		Content: EntryPropose{Data: p.Data},
		Term:    n.persistent.currentTerm,
		Index:   n.persistent.log.lastIndex() + 1,
	}
	return n.appendConfigEntry(p.ID, e)
}

func (n *nodeState) checkLeader(id uint64) (*leader, *ProposalResult) {
	l, ok := n.role.(*leader)
	if ok && l.transferee == None {
		return l, nil
	}
	leader := n.lead
	if ok && l.transferee != None {
		leader = l.transferee
	}
	return nil, &ProposalResult{
		ID:       id,
		Accepted: false,
		Leader:   leader,
		Term:     0,
		Index:    0,
	}
}

func (n *nodeState) appendConfigEntry(id uint64, e Entry) []Output {
	n.persistent.log.appendEntries([]Entry{e})
	result := &ProposalResult{
		ID:       id,
		Accepted: true,
		Leader:   n.id,
		Index:    e.Index,
		Term:     e.Term,
	}
	return slices.Concat(
		[]Output{result},
		n.heartbeat(),
	)
}
