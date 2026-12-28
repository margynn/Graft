package main

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/margynn/graft/core"
)

// kvStore is a minimal in-memory StateMachine with file-backed snapshots.
// Commands have the form "key=value".
type kvStore struct {
	mu      sync.RWMutex
	dir     string // parent cluster dir (for peer snapshot restore)
	id      core.NodeID
	applied core.Index
	data    map[string]string
}

type kvSnapshot struct {
	Applied core.Index        `json:"applied"`
	Data    map[string]string `json:"data"`
}

func newKVStore(dir string, id core.NodeID) *kvStore {
	return &kvStore{
		mu:      sync.RWMutex{},
		dir:     dir,
		id:      id,
		applied: 0,
		data:    make(map[string]string),
	}
}

func (kv *kvStore) snapPath(id core.NodeID) string {
	return filepath.Join(kv.dir, fmt.Sprintf("snapshot-%d.json", id))
}

// Snapshot implements driver.Snapshotter.
func (kv *kvStore) Snapshot(_ context.Context) (core.Index, error) {
	kv.mu.RLock()
	snap := kvSnapshot{Applied: kv.applied, Data: make(map[string]string, len(kv.data))}
	maps.Copy(snap.Data, kv.data)
	kv.mu.RUnlock()

	b, err := json.Marshal(snap)
	if err != nil {
		return 0, fmt.Errorf("snapshot marshal: %w", err)
	}
	path := kv.snapPath(kv.id)
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return 0, fmt.Errorf("snapshot write: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return 0, fmt.Errorf("snapshot rename: %w", err)
	}
	return snap.Applied, nil
}

// Restore implements driver.Snapshotter.
func (kv *kvStore) Restore(_ context.Context, from core.NodeID, _ core.Index) error {
	src := kv.id
	if from != core.None {
		src = from
	}
	b, err := os.ReadFile(kv.snapPath(src))
	if err != nil {
		return fmt.Errorf("restore read: %w", err)
	}
	var snap kvSnapshot
	if err := json.Unmarshal(b, &snap); err != nil {
		return fmt.Errorf("restore unmarshal: %w", err)
	}
	kv.mu.Lock()
	kv.applied = snap.Applied
	kv.data = snap.Data
	if kv.data == nil {
		kv.data = make(map[string]string)
	}
	kv.mu.Unlock()
	return nil
}

// LastApplied implements driver.StateMachine.
func (kv *kvStore) LastApplied(_ context.Context) (core.Index, error) {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	return kv.applied, nil
}

// Apply implements driver.StateMachine.
func (kv *kvStore) Apply(index core.Index, command []byte) ([]byte, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	k, v, ok := strings.Cut(string(command), "=")
	if !ok {
		kv.applied = index
		return nil, nil
	}
	prev := kv.data[k]
	kv.data[k] = v
	kv.applied = index
	return []byte(prev), nil
}

// Get reads a key locally. Call driver.ReadIndex first for a linearizable read.
func (kv *kvStore) Get(key string) (string, bool) {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	v, ok := kv.data[key]
	return v, ok
}

// All returns a copy of all keys in the store.
func (kv *kvStore) All() map[string]string {
	kv.mu.RLock()
	defer kv.mu.RUnlock()
	out := make(map[string]string, len(kv.data))
	maps.Copy(out, kv.data)
	return out
}
