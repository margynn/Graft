package driver

import (
	"errors"
	"fmt"

	"github.com/margynn/graft"
)

// ErrReceiveStopped is returned by Transport.Receive when it will never deliver again.
// It is fatal: the driver stops. Any other Receive error is retried.
var (
	ErrReceiveStopped = errors.New("transport: receive stopped")
	ErrStopped        = errors.New("driver stopped")
)

type NotLeaderError struct {
	Leader graft.NodeID
}

func (e *NotLeaderError) Error() string {
	return fmt.Sprintf("not leader (leader %v)", e.Leader)
}
