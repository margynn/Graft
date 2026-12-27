package core

func (n *nodeState) onAddMember(in *AddMember) []Output {
	l, rejection := n.checkLeader(in.ID)
	if rejection != nil {
		return []Output{rejection}
	}
	if in.Node == n.id ||
		n.hasPendingConfig() ||
		!n.members.addLearner(in.Node) {
		return []Output{&ProposalResult{
			ID:       in.ID,
			Accepted: false,
			Leader:   n.lead,
			Index:    0,
			Term:     0,
		}}
	}
	l.nextIndex[in.Node] = n.persistent.log.lastIndex() + 1
	l.matchIndex[in.Node] = 0
	e := Entry{
		Content: EntryConfig{Config: n.members.toConfig()},
		Term:    n.persistent.currentTerm,
		Index:   n.persistent.log.lastIndex() + 1,
	}
	return n.appendConfigEntry(in.ID, e)
}

func (n *nodeState) onRemoveMember(in *RemoveMember) []Output {
	l, rejection := n.checkLeader(in.ID)
	if rejection != nil {
		return []Output{rejection}
	}
	if in.Node == n.id ||
		n.hasPendingConfig() ||
		!n.members.remove(in.Node) {
		return []Output{&ProposalResult{
			ID:       in.ID,
			Accepted: false,
			Leader:   n.lead,
			Index:    0,
			Term:     0,
		}}
	}
	delete(l.nextIndex, in.Node)
	delete(l.matchIndex, in.Node)
	delete(l.recentActive, in.Node)
	e := Entry{
		Content: EntryConfig{Config: n.members.toConfig()},
		Term:    n.persistent.currentTerm,
		Index:   n.persistent.log.lastIndex() + 1,
	}
	return n.appendConfigEntry(in.ID, e)
}

func (n *nodeState) hasPendingConfig() bool {
	commit := n.volatile.commitIndex
	for _, e := range n.persistent.log.fromIndex(commit + 1) {
		if e.Content.Type() == EntryTypeConfig {
			return true
		}
	}
	return false
}
