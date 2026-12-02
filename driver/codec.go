package driver

import (
	"bytes"
	"encoding/gob"
	"fmt"

	"github.com/margynn/graft"
)

type gobCodec struct{}

func (*gobCodec) Encode(env graft.Envelope) ([]byte, error) {
	if env.Message == nil {
		return nil, fmt.Errorf("encode message: nil message")
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(env); err != nil {
		return nil, fmt.Errorf("encode message: %w", err)
	}
	return buf.Bytes(), nil
}

func (*gobCodec) Decode(data []byte) (graft.Envelope, error) {
	var env graft.Envelope
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&env); err != nil {
		return graft.Envelope{}, fmt.Errorf("decode message: %w", err)
	}
	if env.Message == nil {
		return graft.Envelope{}, fmt.Errorf("decode message: nil message")
	}
	return env, nil
}
