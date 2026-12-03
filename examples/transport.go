package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/margynn/graft"
	"github.com/margynn/graft/driver"
)

type transport struct {
	nodes map[graft.NodeID]string
	lns   map[graft.NodeID]net.Listener
}

var _ driver.Transport = (*transport)(nil)

func newTransport(peers []graft.NodeID) (*transport, error) {
	// Listen on random ports
	lns := make(map[graft.NodeID]net.Listener, len(peers))
	nodes := make(map[graft.NodeID]string, len(peers))
	for _, id := range peers {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, fmt.Errorf("listen: %w", err)
		}
		lns[id], nodes[id] = ln, ln.Addr().String()
	}
	return &transport{
		nodes,
		lns,
	}, nil
}

// Send implements [driver.Transport].
func (t *transport) Send(ctx context.Context, to graft.NodeID, payload []byte) error {
	url := "http://" + t.nodes[to] + "/raft"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("send %d: %w", to, err)
	}
	if err := resp.Body.Close(); err != nil {
		return fmt.Errorf("close: %w", err)
	}
	return nil
}

func (t *transport) serve(id graft.NodeID, d *driver.D) error {
	ln, ok := t.lns[id]
	if !ok {
		return errors.New("unknown node")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /raft", func(w http.ResponseWriter, r *http.Request) {
		payload, err := io.ReadAll(io.LimitReader(r.Body, 64<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := d.Deliver(r.Context(), payload); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	})
	//nolint:exhaustruct_v5 // stdlib struct: keep its defaults
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	if err := srv.Serve(ln); err != nil {
		return fmt.Errorf("serve: %w", err)
	}
	return nil
}
