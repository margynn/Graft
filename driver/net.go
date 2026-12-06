package driver

import (
	"context"
	"log/slog"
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
	log *slog.Logger,
) error {
	for {
		select {
		case <-ctx.Done():
			return nil

		case env := <-mailbox:
			sctx, cancel := context.WithTimeout(ctx, timeout)
			if err := t.Send(sctx, to, EncodeEnvelope(env)); err != nil {
				log.Debug("send failed", slog.Uint64("to", uint64(to)), slog.Any("err", err))
			}
			cancel()
		}
	}
}
