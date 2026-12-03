package main

import (
	"context"
	"encoding/binary"
	"io"
	"net"

	"github.com/margynn/graft"
	"github.com/margynn/graft/driver"
)

type transport struct {
	listener net.Listener
}

var _ driver.Transport = (*transport)(nil)

func newTransport() (*transport, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	return &transport{listener: l}, nil
}

// Receive implements [driver.Transport].
func (t *transport) Receive(ctx context.Context) ([]byte, error) {
	// Wire format (length-prefix framing):
	//
	// +----------------------+----------------------+
	// | Length (4 bytes)     | Payload (N bytes)    |
	// +----------------------+----------------------+
	// | uint32, big-endian   | []byte                |
	// +----------------------+----------------------+
	//
	// TCP is a byte stream, so framing allows the receiver to
	// reconstruct complete messages regardless of packet boundaries.

	conn, err := t.listener.Accept()
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() {
		conn.Close()
	})
	defer stop()
	var size uint32
	if err := binary.Read(conn, binary.BigEndian, &size); err != nil {
		return nil, err
	}
	data := make([]byte, size)
	_, err = io.ReadFull(conn, data)
	return data, err
}

// Send implements [driver.Transport].
func (t *transport) Send(ctx context.Context, to graft.NodeID, data []byte) error {
	conn, err := t.listener.Accept() // todo: get from a map[id]conn

	stop := context.AfterFunc(ctx, func() {
		conn.Close()
	})
	defer stop()
	if err := binary.Write(conn, binary.BigEndian, uint32(len(data))); err != nil {
		return err
	}
	_, err = conn.Write(data)
	return err
}
