package main

import (
	"context"
	"fmt"
	"sync"

	"github.com/margynn/graft/core"
	"github.com/margynn/graft/driver"
)

// memTransport is a minimal in-memory Transport routing messages directly to peers' Deliver.
type memTransport struct {
	mu    sync.RWMutex
	peers map[core.NodeID]*driver.D
}

func newMemTransport() *memTransport {
	return &memTransport{
		mu:    sync.RWMutex{},
		peers: make(map[core.NodeID]*driver.D),
	}
}

func (t *memTransport) register(id core.NodeID, d *driver.D) {
	t.mu.Lock()
	t.peers[id] = d
	t.mu.Unlock()
}

func (t *memTransport) unregister(id core.NodeID) {
	t.mu.Lock()
	delete(t.peers, id)
	t.mu.Unlock()
}

// Send implements driver.Transport.
func (t *memTransport) Send(ctx context.Context, to core.NodeID, payload []byte) error {
	t.mu.RLock()
	peer := t.peers[to]
	t.mu.RUnlock()
	if peer == nil {
		return fmt.Errorf("peer %d unreachable", to)
	}
	return peer.Deliver(ctx, payload)
}
