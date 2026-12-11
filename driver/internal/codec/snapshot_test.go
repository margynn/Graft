package codec

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/margynn/graft"
)

func chunk(data []byte, done bool) *Chunk {
	return &Chunk{
		Msg: env(
			&graft.InstallSnapshot{
				Term:              3,
				LeaderID:          1,
				LastIncludedIndex: 42,
				LastIncludedTerm:  2,
			},
		),
		Offset: 1 << 20,
		Data:   data,
		Done:   done,
	}
}

// Invariant: decode(encode(f)) == f for chunks and acks, the envelope included.
func TestSnapshotRoundTrip(t *testing.T) {
	t.Parallel()

	first := chunk([]byte("abc"), false)
	first.Offset = 0
	tests := map[string]Frame{
		"chunk first":       first,
		"chunk middle":      chunk(bytes.Repeat([]byte{0xff}, 1<<16), false),
		"chunk last empty":  chunk([]byte{}, true), // decoded data is never nil
		"chunk last filled": chunk([]byte("z"), true),
		"ack":               &Ack{Term: 1 << 63, Index: 1 << 62, Offset: 1 << 40},
	}
	for name, want := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got, err := DecodeFrame(EncodeFrame(want))
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		})
	}
}

func TestDecodeSnapshotInvalid(t *testing.T) {
	t.Parallel()

	valid := EncodeFrame(chunk([]byte("abc"), true))
	body := valid[:len(valid)-4]
	notSnapshot := appendEnvelope([]byte{kindChunk}, env(&graft.TimeoutNow{Term: 1}))

	tests := map[string][]byte{
		"chunk truncated":      valid[:len(valid)-1],
		"chunk missing fields": appendIntegrityChecksum(body[:len(body)-2]),
		"chunk trailing bytes": appendIntegrityChecksum(append(bytes.Clone(body), 0)),
		"chunk not a snapshot": appendIntegrityChecksum(append(notSnapshot, 0, 0, 0)),
		"ack missing fields":   appendIntegrityChecksum(append([]byte{kindAck}, raw(1, 2)...)),
		"ack trailing bytes": appendIntegrityChecksum(
			append([]byte{kindAck}, raw(1, 2, 3, 4)...),
		),
	}
	for name, b := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if f, err := DecodeFrame(b); err == nil {
				t.Fatalf("decoded %+v, want an error", f)
			}
		})
	}
}

// Encoding a chunk around another message is a programming error.
func TestEncodeChunkWrongMessagePanics(t *testing.T) {
	t.Parallel()

	defer func() {
		if recover() == nil {
			t.Fatal("no panic")
		}
	}()
	EncodeFrame(&Chunk{Msg: env(&graft.TimeoutNow{Term: 1})})
}
