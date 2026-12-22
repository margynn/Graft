package driver

import (
	"errors"
	"fmt"

	graft "github.com/margynn/graft/core"
)

var (
	// ErrStopped is returned once the driver is stopped.
	ErrStopped = errors.New("driver: stopped")

	// ErrProposalLost is returned by Execute when another leader overwrote the command
	// before it committed. It was never applied: safe to retry.
	ErrProposalLost = errors.New("proposal is lost")
)

// NotLeaderError rejects a proposal to a node that does not lead. Leader is a hint
// (graft.None if unknown). The command was never applied: safe to retry there.
type NotLeaderError struct {
	Leader graft.NodeID
}

func (e *NotLeaderError) Error() string {
	return fmt.Sprintf("driver: not leader (leader %v)", e.Leader)
}
