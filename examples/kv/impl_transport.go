package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/margynn/graft/core"
	"github.com/margynn/graft/driver"
)

type transport struct {
	mu      sync.RWMutex
	nodes   map[core.NodeID]string
	servers []*http.Server
	served  sync.WaitGroup
}

var _ driver.Transport = (*transport)(nil)

func newTransport() *transport {
	return &transport{
		nodes: map[core.NodeID]string{},
	}
}

// listen starts the HTTP server for node id if not already running.
func (t *transport) listen(id core.NodeID, lookup func() *driver.D) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.nodes[id]; ok {
		return nil
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /raft", func(w http.ResponseWriter, r *http.Request) {
		d := lookup()
		if d == nil {
			http.Error(w, "node down", http.StatusServiceUnavailable)
			return
		}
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
	t.nodes[id] = ln.Addr().String()
	t.servers = append(t.servers, srv)
	t.served.Go(func() {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			slog.Error("serve", slog.Any("node", id), slog.Any("err", err))
		}
	})
	return nil
}

// Close stops all HTTP servers.
func (t *transport) Close() error {
	t.mu.Lock()
	servers := t.servers
	t.servers = nil
	t.mu.Unlock()

	var errs []error
	for _, srv := range servers {
		errs = append(errs, srv.Close())
	}
	t.served.Wait()
	return errors.Join(errs...)
}

// Send implements [driver.Transport].
func (t *transport) Send(ctx context.Context, to core.NodeID, payload []byte) error {
	t.mu.RLock()
	addr := t.nodes[to]
	t.mu.RUnlock()
	if addr == "" {
		return fmt.Errorf("send %d: unknown node", to)
	}
	url := "http://" + addr + "/raft"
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
