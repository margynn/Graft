package driver

import (
	"context"
	"io"
	"log/slog"
	"time"

	"github.com/margynn/graft"
	"github.com/margynn/graft/driver/internal/codec"
)

// sender holds what a Send needs; stateless, shared by every peer.
type sender struct {
	transport   Transport
	snapshotter Snapshotter
	timeout     time.Duration
	log         *slog.Logger
}

// deliver sends env, bounded by timeout. A failure is dropped: Raft resends.
func (s *sender) deliver(ctx context.Context, env graft.Envelope) {
	var err error
	if _, ok := env.Message.(*graft.InstallSnapshot); ok {
		err = s.sendSnapshot(ctx, env, s.timeout) // N chunks
	} else {
		ctx, cancel := context.WithTimeout(ctx, s.timeout)
		defer cancel()
		err = s.transport.Send(ctx, env.To, codec.EncodeFrame(&codec.Envelope{Envelope: env}))
	}
	if err != nil {
		s.log.Debug("send failed", slog.Uint64("to", uint64(env.To)), slog.Any("err", err))
	}
}

const chunkSize = 16 // 16bytes

// sendSnapshot streams the state machine to to as chunks; env is carried unchanged.
func (s *sender) sendSnapshot(
	ctx context.Context,
	env graft.Envelope,
	timeout time.Duration,
) error {
	_, r, err := s.snapshotter.Snapshot(ctx)
	if err != nil {
		return err
	}
	defer r.Close()
	buf := make([]byte, chunkSize)

	for offset := uint64(0); ; {
		n, err := io.ReadFull(r, buf)
		done := err == io.EOF || err == io.ErrUnexpectedEOF
		if err != nil && !done {
			return err
		}
		chunk := &codec.Chunk{
			Msg:    env,
			Offset: offset,
			Data:   buf[:n],
			Done:   done,
		}
		sctx, cancel := context.WithTimeout(ctx, timeout)
		err = s.transport.Send(sctx, env.To, codec.EncodeFrame(chunk))
		cancel()

		if err != nil {
			return err // abort: the follower drops the partial snapshot, the leader retries
		}
		if done {
			return nil
		}
		offset += uint64(n)
	}
}
