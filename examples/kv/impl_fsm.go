package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/margynn/graft/core"
	"github.com/margynn/graft/driver"
)

// command is what clients Propose, JSON-encoded. ID is unique per command and kept
// across client retries: a retry is a new log entry (new index), only ID spots it.
type command struct {
	ID    string `json:"id"`
	Op    string `json:"op"` // "put" or "delete"
	Key   string `json:"key"`
	Value []byte `json:"value,omitempty"`
}

func (c *command) encode() []byte {
	data, _ := json.MarshalIndent(c, "\t", "\t")
	return data
}

// dedupWindow is how many indexes a command ID is remembered. A retry arriving later
// is applied again. Index-based, so every node evicts the same IDs.
const dedupWindow = 1000

// stateMachine is a KV store. Each Apply rewrites the whole state (data, seen IDs and
// index) atomically, so the index and the dedup table are persisted with its effects.
type stateMachine struct {
	dataPath string
	snapDir  string

	Index core.Index         `json:"index"`
	Data  map[string][]byte  `json:"data"`
	Seen  map[string]applied `json:"seen"` // command ID -> its first apply
}

// applied is a command's first apply, replayed to its retries.
type applied struct {
	Index  core.Index `json:"index"`
	Result []byte     `json:"result,omitempty"`
}

var _ driver.StateMachine = (*stateMachine)(nil)

func newStateMachine(dataPath, snapDir string) (*stateMachine, error) {
	s := &stateMachine{
		dataPath: dataPath,
		snapDir:  snapDir,
		Index:    0,
		Data:     map[string][]byte{},
		Seen:     map[string]applied{},
	}
	b, err := os.ReadFile(dataPath)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil // fresh node
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", dataPath, err)
	}
	if err := json.Unmarshal(b, s); err != nil {
		return nil, fmt.Errorf("unmarshal %s: %w", dataPath, err)
	}
	return s, nil
}

// LastApplied implements [driver.StateMachine].
func (s *stateMachine) LastApplied(_ context.Context) (core.Index, error) {
	return s.Index, nil
}

// Apply implements [driver.StateMachine]. An invalid command is a no-op: every node
// skips it the same way. A retried command (ID already seen) is not applied again: it
// returns the first result.
func (s *stateMachine) Apply(index core.Index, data []byte) ([]byte, error) {
	var c command
	var res []byte
	if json.Unmarshal(data, &c) == nil {
		if a, ok := s.Seen[c.ID]; ok && c.ID != "" {
			return a.Result, s.persist(index)
		}
		switch c.Op {
		case "put":
			res = s.Data[c.Key]
			s.Data[c.Key] = c.Value
		case "delete":
			res = s.Data[c.Key]
			delete(s.Data, c.Key)
		}
		if c.ID != "" {
			s.Seen[c.ID] = applied{Index: index, Result: res}
		}
	}
	return res, s.persist(index)
}

// persist evicts IDs older than dedupWindow, then writes the state with index.
func (s *stateMachine) persist(index core.Index) error {
	for id, a := range s.Seen {
		if index-a.Index >= dedupWindow {
			delete(s.Seen, id)
		}
	}
	s.Index = index
	b, err := json.MarshalIndent(s, "\t", "\t")
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}
	return writeAtomic(s.dataPath, b)
}

func (s *stateMachine) snapPath(index core.Index) string {
	return filepath.Join(s.snapDir, fmt.Sprintf("%d.json", index))
}

// Restore implements [driver.Snapshotter].
func (s *stateMachine) Restore(_ context.Context, _ core.NodeID, index core.Index) error {
	b, err := os.ReadFile(s.snapPath(index))
	if err != nil {
		return fmt.Errorf("read snapshot %d: %w", index, err)
	}
	var next stateMachine
	if err := json.Unmarshal(b, &next); err != nil {
		return fmt.Errorf("unmarshal snapshot %d: %w", index, err)
	}
	if err := writeAtomic(s.dataPath, b); err != nil {
		return err
	}
	s.Index = next.Index
	s.Data = next.Data
	s.Seen = next.Seen
	return nil
}

// Snapshot implements [driver.Snapshotter].
func (s *stateMachine) Snapshot(_ context.Context) (core.Index, error) {
	if err := os.MkdirAll(s.snapDir, 0o755); err != nil {
		return 0, fmt.Errorf("mkdir %s: %w", s.snapDir, err)
	}
	b, err := json.MarshalIndent(s, "\t", "\t")
	if err != nil {
		return 0, fmt.Errorf("marshal snapshot: %w", err)
	}
	if err := writeAtomic(s.snapPath(s.Index), b); err != nil {
		return 0, err
	}
	return s.Index, nil
}
