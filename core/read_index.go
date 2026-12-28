package core

func (n *nodeState) onReadIndex(in *ReadIndex) []Output {
	l, ok := n.role.(*leader)
	if !ok {
		return []Output{
			&Result{
				ID:     in.ID,
				Leader: n.lead,
				Term:   0,
				Index:  0,
			},
		}
	}
	// leader must have committed noop for the current term
	if n.persistent.log.termAt(n.volatile.commitIndex) != n.persistent.currentTerm {
		return []Output{
			&Result{
				ID:     in.ID,
				Leader: n.id,
				Term:   0,
				Index:  0,
			},
		}
	}
	idx := n.volatile.commitIndex
	if n.members.voters.len() == 1 { // single node cluster
		return []Output{
			&Result{
				ID:     in.ID,
				Index:  idx,
				Term:   n.persistent.currentTerm,
				Leader: n.id,
			},
		}
	}
	l.readSeq++
	l.pendingReads = append(l.pendingReads, pendingRead{
		id:    in.ID,
		index: idx,
		seq:   l.readSeq,
		acks:  map[NodeID]struct{}{n.id: {}},
	})
	return n.heartbeat()
}

func (n *nodeState) ackReads(l *leader, from NodeID, seq uint64) []Output {
	if len(l.pendingReads) == 0 || !n.members.voters.contains(from) {
		return nil
	}
	var out []Output
	kept := l.pendingReads[:0]
	for _, r := range l.pendingReads {
		if seq >= r.seq {
			r.acks[from] = struct{}{}
		}
		if n.quorum() <= len(r.acks) {
			// clean up from pendingReads on ack
			out = append(out, &Result{
				ID:     r.id,
				Leader: n.id,
				Index:  r.index,
				Term:   n.persistent.currentTerm,
			})
			continue
		}
		kept = append(kept, r)
	}
	l.pendingReads = kept
	return out
}
