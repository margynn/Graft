package driver

import (
	"errors"
	"fmt"

	"github.com/margynn/graft"
)

var (
	// ErrReceiveStopped is returned by Transport.Receive when it will never deliver
	// again. It is fatal: the driver stops. Any other Receive error is retried.
	ErrReceiveStopped = errors.New("transport: receive stopped")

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
