package driver

import (
	"context"
	"errors"
	"time"

	"github.com/margynn/graft"
)

// receive reads the transport, decodes and feeds inbox. retry paces a failing transport.
func receive(
	ctx context.Context,
	t Transport,
	inbox chan<- graft.Envelope,
	retry time.Duration,
) error {
	for {
		payload, err := t.Receive(ctx)
		if ctx.Err() != nil {
			return nil //nolint:nilerr // normal stop.
		}
		if errors.Is(err, ErrReceiveStopped) {
			return err
		}
		if err != nil {
			// prevent busy loop on broken transport.
			select {
			case <-time.After(retry):

			case <-ctx.Done():
				return nil
			}
			continue // transient: never fatal (log later).
		}
		env, err := decodeEnvelope(payload)
		if err != nil {
			continue // invalid payload: drop.
		}
		select {
		case inbox <- env: // blocks: backpressure to the transport.

		case <-ctx.Done():
			return nil
		}
	}
}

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
