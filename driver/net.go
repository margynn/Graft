package driver

import (
	"context"
	"time"

	"github.com/margynn/graft"
)

// send drains one peer's mailbox into the transport, each Send bounded by timeout.
func send(
	ctx context.Context,
	t Transport,
	to graft.NodeID,
	mailbox <-chan graft.Envelope,
	timeout time.Duration,
) error {
	for {
		select {
		case <-ctx.Done():
			return nil

		case env := <-mailbox:
			sctx, cancel := context.WithTimeout(ctx, timeout)
			_ = t.Send(sctx, to, encodeEnvelope(env))
			cancel()
		}
	}
}
