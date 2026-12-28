package core

func (n *nodeState) onTransferLeadership(to NodeID) []Output {
	l, ok := n.role.(*leader)
	if !ok || to == n.id || !n.members.voters.contains(to) {
		return nil
	}
	l.transferee = to
	l.transferTicks = 0
	return n.maybeSendTimeoutNow(l)
}

// maybeSendTimeoutNow fires once the transferee's log is up to date; otherwise
// catches it up first (thesis §3.10).
func (n *nodeState) maybeSendTimeoutNow(l *leader) []Output {
	to := l.transferee
	if l.matchIndex[to] == n.persistent.log.lastIndex() {
		return []Output{n.send(to, &TimeoutNow{Term: n.persistent.currentTerm})}
	}
	return []Output{n.sendAppendEntries(to, l.nextIndex[to], l.readSeq)}
}
