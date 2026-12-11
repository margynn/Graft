package driver

import (
	"context"
	"log/slog"
	"time"

	"github.com/margynn/graft"
)

// sender holds what a Send needs; stateless, shared by every peer.
type sender struct {
	transport Transport
	timeout   time.Duration
	log       *slog.Logger
}

// deliver sends env, bounded by timeout. A failure is dropped: Raft resends.
func (s sender) deliver(ctx context.Context, env graft.Envelope) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	if err := s.transport.Send(ctx, env.To, EncodeEnvelope(env)); err != nil {
		s.log.Debug("send failed", slog.Uint64("to", uint64(env.To)), slog.Any("err", err))
	}
}

// // send drains one peer's mailbox into the transport, each Send bounded by timeout.
// func send(
// 	ctx context.Context,
// 	t Transport,
// 	to graft.NodeID,
// 	mailbox <-chan graft.Envelope,
// 	timeout time.Duration,
// 	log *slog.Logger,
// ) error {
// 	for {
// 		select {
// 		case <-ctx.Done():
// 			return nil

// 		case env := <-mailbox:
// 			sctx, cancel := context.WithTimeout(ctx, timeout)
// 			if err := t.Send(sctx, to, EncodeEnvelope(env)); err != nil {
// 				log.Debug("send failed", slog.Uint64("to", uint64(to)), slog.Any("err", err))
// 			}
// 			cancel()

// 			// var err error
// 			// if _, ok := env.Message.(*graft.InstallSnapshot); ok {
// 			// 	err = sendSnapshot(ctx, t, snap, to, env, timeout) // N chunks
// 			// } else {
// 			// 	sctx, cancel := context.WithTimeout(ctx, timeout)
// 			// 	err = t.Send(sctx, to, EncodeEnvelope(env))
// 			// 	cancel()
// 			// }
// 		}
// 	}
// }

// // sendSnapshot streams the state machine to to as chunks; env is carried unchanged.
// func sendSnapshot(ctx context.Context, t Transport, snap Snapshotter, to graft.NodeID,
// 	env graft.Envelope, timeout time.Duration,
// ) error {
// 	_, r, err := snap.Snapshot(ctx)
// 	if err != nil {
// 		return err
// 	}
// 	defer r.Close()
// 	buf := make([]byte, graft.MaxBytesPerMsg)
// 	for offset := uint64(0); ; {
// 		n, err := io.ReadFull(r, buf)
// 		done := err == io.EOF || err == io.ErrUnexpectedEOF
// 		if err != nil && !done {
// 			return err
// 		}
// 		chunk := snapshotChunk{Msg: env, Offset: offset, Data: buf[:n], Done: done}
// 		sctx, cancel := context.WithTimeout(ctx, timeout)
// 		err = t.Send(sctx, to, EncodeSnapshotChunk(chunk))
// 		cancel()
// 		if err != nil {
// 			return err // abort: the follower drops the partial snapshot, the leader retries
// 		}
// 		if done {
// 			return nil
// 		}
// 		offset += uint64(n)
// 	}
// }
