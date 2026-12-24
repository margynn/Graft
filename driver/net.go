package driver

import (
	"context"
	"log/slog"
	"time"

	"github.com/margynn/graft/core"
	"github.com/margynn/graft/driver/codec"
)

// sender holds what a Send needs; stateless, shared by every peer.
type sender struct {
	transport Transport
	timeout   time.Duration
	log       *slog.Logger
}

// deliver sends env, bounded by timeout. A failure is dropped: Raft resends.
func (s *sender) deliver(
	ctx context.Context,
	env core.Envelope,
) {
	if err := s.sendFrame(ctx, env.To, &codec.Envelope{Envelope: env}); err != nil {
		s.log.Debug("send failed",
			slog.Uint64("to", uint64(env.To)),
			slog.Any("err", err),
		)
	}
}

func (s *sender) sendFrame(ctx context.Context, to core.NodeID, frame codec.Frame) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.transport.Send(ctx, to, codec.EncodeFrame(frame))
}
