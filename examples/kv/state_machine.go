package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"github.com/margynn/graft"
	"github.com/margynn/graft/driver"
)

// command is what clients Propose, JSON-encoded.
type command struct {
	Op    string `json:"op"` // "put" or "delete"
	Key   string `json:"key"`
	Value []byte `json:"value,omitempty"`
}

func (c *command) encode() []byte {
	data, _ := json.Marshal(c)
	return data
}

// stateMachine is a KV store. Each Apply rewrites the whole state (data and index)
// atomically, so the index is persisted with its effects.
type stateMachine struct {
	path  string
	Index graft.Index       `json:"index"`
	Data  map[string][]byte `json:"data"`
}

var _ driver.StateMachine = (*stateMachine)(nil)

func newStateMachine(path string) (*stateMachine, error) {
	s := &stateMachine{path: path, Index: 0, Data: map[string][]byte{}}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil // fresh node
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	if err := json.Unmarshal(b, s); err != nil {
		return nil, fmt.Errorf("unmarshal %s: %w", path, err)
	}
	return s, nil
}

// LastApplied implements [driver.StateMachine].
func (s *stateMachine) LastApplied(_ context.Context) (graft.Index, error) {
	return s.Index, nil
}

// Apply implements [driver.StateMachine]. An invalid command is a no-op: every node
// skips it the same way.
func (s *stateMachine) Apply(_ context.Context, index graft.Index, data []byte) ([]byte, error) {
	var c command
	var res []byte
	if json.Unmarshal(data, &c) == nil {
		switch c.Op {
		case "put":
			res = s.Data[c.Key]
			s.Data[c.Key] = c.Value
		case "delete":
			res = s.Data[c.Key]
			delete(s.Data, c.Key)
		}
	}
	s.Index = index
	b, err := json.Marshal(s)
	if err != nil {
		return nil, fmt.Errorf("marshal: %w", err)
	}
	return res, writeAtomic(s.path, b)
}
