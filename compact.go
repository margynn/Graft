package graft

func (n *nodeState) onCompact(index Index) []Output {
	if index <= n.persistent.log.snapshotIndex {
		return nil // noop
	}
	if index > n.volatile.commitIndex {
		return nil // safety: cannot compact uncommitted
	}
	n.persistent.log.compact(index)
	return nil
}
