package codec

import (
	"errors"
	"fmt"
)

// maxFrameSize bounds what DecodeFrame accepts, checked before decoding.
const maxFrameSize = 64 << 20

// Frame is what travels on the Transport: a core envelope or a driver message.
//
//sumtype:decl
type Frame interface{ isFrame() }

func (*Envelope) isFrame() {}
func (*Chunk) isFrame()    {}
func (*Ack) isFrame()      {}

// Frame kinds: part of the wire format, append only.
const (
	kindInvalid byte = iota
	kindEnvelope
	kindChunk
	kindAck
)

// EncodeFrame encodes f for Transport.Send.
func EncodeFrame(f Frame) []byte {
	// Wire format:
	//
	//   frame = kind:u8
	//         | body
	//         | crc32c:u32le
	//
	//   body by kind:
	//
	//     1 envelope (see appendEnvelope)
	//     2 chunk    (see appendChunk)
	//     3 ack      (see appendAck)
	//
	// CRC32C covers all preceding bytes.
	var b []byte
	switch f := f.(type) {
	case *Envelope:
		b = appendEnvelope(append(b, kindEnvelope), f.Envelope)
	case *Chunk:
		b = appendChunk(append(b, kindChunk), f)
	case *Ack:
		b = appendAck(append(b, kindAck), f)
	default:
		panic(fmt.Sprintf("codec: encode unknown frame %T", f))
	}
	return appendIntegrityChecksum(b)
}

// DecodeFrame decodes a payload produced by EncodeFrame.
func DecodeFrame(b []byte) (_ Frame, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("decode frame: %v", r)
		}
	}()

	if len(b) > maxFrameSize {
		return nil, fmt.Errorf("frame of %d bytes exceeds %d", len(b), maxFrameSize)
	}
	b = verifyIntegrityChecksum(b)
	var f Frame
	switch kind := u8(&b); kind {
	case kindEnvelope:
		f = &Envelope{Envelope: decodeEnvelope(&b)}
	case kindChunk:
		f = decodeChunk(&b)
	case kindAck:
		f = decodeAck(&b)
	default:
		return nil, fmt.Errorf("unknown frame kind %d", kind)
	}
	if len(b) != 0 {
		return nil, errors.New("trailing bytes")
	}
	return f, nil
}
