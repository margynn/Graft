package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/margynn/graft"
	"github.com/margynn/graft/driver"
)

type stateMachine struct {
	f  *os.File
	kv *kv
}

var _ driver.StateMachine = (*stateMachine)(nil)

func newStateMachine(path string) (*stateMachine, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	s := &stateMachine{
		f: f,
		kv: &kv{
			Index: 0,
			Data:  make(map[string][]byte),
		},
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, fmt.Errorf("readall: %w", err)
	}
	if len(data) > 0 {
		if err := json.Unmarshal(data, s.kv); err != nil {
			return nil, fmt.Errorf("unmarshall: %w", err)
		}
	}
	return s, nil
}

// LastApplied implements [driver.StateMachine].
func (s *stateMachine) LastApplied(_ context.Context) (graft.Index, error) {
	return s.kv.Index, nil
}

// Apply implements [driver.StateMachine].
func (s *stateMachine) Apply(_ context.Context, index graft.Index, command []byte) error {
	s.kv.Index = index
	_, err := s.kv.exec(command)
	if err != nil {
		return err
	}
	data, err := json.Marshal(s.kv)
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}
	if _, err := s.f.Write(data); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	if err := s.f.Sync(); err != nil {
		return fmt.Errorf("sync : %w", err)
	}
	return nil
}

type kv struct {
	Index graft.Index       `json:"index"`
	Data  map[string][]byte `json:"data"`
}

const (
	opGet byte = iota
	opPut
	opDelete
)

var errInvalidCommand = errors.New("invalid command")

func (s *kv) exec(cmd []byte) ([]byte, error) {
	// Wire format:
	//
	// PUT:    [OP:1][KEY_LEN:2][VALUE_LEN:4][KEY][VALUE]
	// GET:    [OP:1][KEY_LEN:2][KEY]
	// DELETE: [OP:1][KEY_LEN:2][KEY]

	if len(cmd) < 3 {
		return nil, errInvalidCommand
	}
	op := cmd[0]
	keyLen := int(binary.BigEndian.Uint16(cmd[1:3]))
	if len(cmd) < 3+keyLen {
		return nil, errInvalidCommand
	}
	key := string(cmd[3 : 3+keyLen])
	value := cmd[3+keyLen:]

	switch op {
	case opGet:
		return s.Data[key], nil

	case opPut:
		if len(value) < 4 {
			return nil, errInvalidCommand
		}
		n := int(binary.BigEndian.Uint32(value[:4]))
		if len(value) != 4+n {
			return nil, errInvalidCommand
		}
		s.Data[key] = append([]byte(nil), value[4:]...)

	case opDelete:
		if len(value) != 0 {
			return nil, errInvalidCommand
		}
		delete(s.Data, key)

	default:
		return nil, errInvalidCommand
	}

	return nil, nil
}
