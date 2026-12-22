package codec

import (
	"bytes"
	"testing"

	graft "github.com/margynn/graft/core"
)

func TestDecodeFrameInvalid(t *testing.T) {
	t.Parallel()

	valid := encodeEnv(env(&graft.TimeoutNow{Term: 1}))
	tests := map[string][]byte{
		"nil":                   nil,
		"shorter than checksum": {1, 2, 3},
		"checksum only":         appendIntegrityChecksum(nil),
		"corrupted checksum": append(
			bytes.Clone(valid[:len(valid)-1]),
			valid[len(valid)-1]^0xff,
		),
		"too large":    make([]byte, maxFrameSize+1),
		"invalid kind": appendIntegrityChecksum([]byte{kindInvalid}),
		"unknown kind": appendIntegrityChecksum([]byte{kindAck + 1}),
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

// Encoding a nil frame is a programming error.
func TestEncodeFrameNilPanics(t *testing.T) {
	t.Parallel()

	defer func() {
		if recover() == nil {
			t.Fatal("no panic")
		}
	}()
	EncodeFrame(nil)
}
