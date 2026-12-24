package harness

import (
	"errors"
	"fmt"

	"github.com/margynn/graft/core"
)

// checkSend checks a Send: the node builds the Envelope, so From is always its own id.
func checkSend(id core.NodeID, s *core.Send) error {
	if s.From != id {
		return fmt.Errorf("send from %d by node %d", s.From, id)
	}
	return nil
}

// checkProposal checks the outputs of a Propose: exactly one ProposalResult, anywhere
// (checkOrder already rejects more than one), and returns it.
func checkProposal(out []core.Output) (*core.ProposalResult, error) {
	for _, o := range out {
		if r, ok := o.(*core.ProposalResult); ok {
			return r, nil
		}
	}
	return nil, errors.New("no ProposalResult for a Propose")
}

// checkOrder checks the I/O contract within one Step (io.go): no Send before a Persist*
// (persist before send, Figure 2), Commit last (applied only once persisted), and at
// most one ProposalResult (one per Propose, see checkProposal).
func checkOrder(out []core.Output) error {
	sent, proposals := false, 0
	for i, o := range out {
		switch o.(type) {
		case *core.Persist:
			if sent {
				return fmt.Errorf("output %d: %T after a Send", i, o)
			}

		case *core.Send:
			sent = true

		case *core.Commit:
			_, trailingSnapshot := out[len(out)-1].(*core.Snapshot)
			if i != len(out)-1 && (i != len(out)-2 || !trailingSnapshot) {
				return fmt.Errorf("output %d: Commit not last of %d", i, len(out))
			}

		case *core.ProposalResult:
			proposals++
			if proposals > 1 {
				return fmt.Errorf("output %d: several ProposalResult", i)
			}

		default:
			continue
		}
	}
	return nil
}
