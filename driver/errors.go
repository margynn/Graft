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
)

// NotLeaderError rejects a proposal to a node that does not lead. Leader is a hint
// (graft.None if unknown): retry there.
type NotLeaderError struct {
	Leader graft.NodeID
}

func (e *NotLeaderError) Error() string {
	return fmt.Sprintf("driver: not leader (leader %v)", e.Leader)
}
