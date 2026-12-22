package driver

import (
	"context"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"time"

	graft "github.com/margynn/graft/core"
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
func (s *sender) deliver(
	ctx context.Context,
	env graft.Envelope,
	snap *Snapshot,
) {
	var err error
	if m, ok := env.Message.(*graft.InstallSnapshot); ok {
		err = s.sendSnapshot(ctx, env.To, *m, snap)
	} else {
		err = s.sendFrame(ctx, env.To, &codec.Envelope{
			Envelope: env,
		})
	}
	if err != nil {
		s.log.Debug("send failed",
			slog.Uint64("to", uint64(env.To)),
			slog.Any("err", err),
		)
	}
}

func (s *sender) sendFrame(ctx context.Context, to graft.NodeID, frame codec.Frame) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	return s.transport.Send(ctx, to, codec.EncodeFrame(frame))
}

// sendSnapshot streams the state machine as chunks with the supplied metadata.
func (s *sender) sendSnapshot(
	ctx context.Context,
	to graft.NodeID,
	msg graft.InstallSnapshot,
	snap *Snapshot,
) error {
	if snap == nil {
		return fmt.Errorf("snapshot unavailable")
	}
	if snap.Index != msg.LastIncludedIndex {
		return fmt.Errorf(
			"snapshot index mismatch: got %d, want %d",
			snap.Index, msg.LastIncludedIndex,
		)
	}
	r, err := snap.Open(ctx)
	if err != nil {
		return err
	}
	defer r.Close()

	for c, err := range readChunks(r) {
		if err != nil {
			return err
		}
		frame := &codec.Chunk{
			Snapshot: msg,
			Offset:   c.offset,
			Data:     c.data,
			Done:     c.done,
		}
		if err := s.sendFrame(ctx, to, frame); err != nil {
			return err
		}
	}
	return nil
}

// todo: make configurable ?
const chunkSize = 16 // 16bytes

type chunk struct {
	offset uint64
	data   []byte
	done   bool
}

func readChunks(r io.Reader) iter.Seq2[chunk, error] {
	return func(yield func(chunk, error) bool) {
		buf := make([]byte, chunkSize)
		var offset uint64
		for {
			n, err := io.ReadFull(r, buf)
			done := err == io.EOF || err == io.ErrUnexpectedEOF
			if err != nil && !done {
				yield(chunk{}, err)
				return
			}
			c := chunk{
				offset: offset,
				data:   buf[:n],
				done:   done,
			}
			if !yield(c, nil) || done {
				return
			}
			offset += uint64(n)
		}
	}
}
