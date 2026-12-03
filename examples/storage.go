package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"os"
	"strings"

	"github.com/margynn/graft/driver"
)

type store struct {
	f    *os.File
	data map[string][]byte
}

var _ driver.Storage = (*store)(nil)

func newStore(path string) (*store, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	s := &store{f: f, data: make(map[string][]byte)}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), 64<<20)
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), ":")
		if !ok {
			return nil, errors.New("invalid log")
		}
		s.data[k], err = hex.DecodeString(v)
		if err != nil {
			return nil, fmt.Errorf("decode hex: %w", err)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	return s, nil
}

// Get implements [driver.Storage].
func (s *store) Get(_ context.Context, key string) ([]byte, error) {
	return s.data[key], nil // nil if absent, as driver.Storage requires
}

// List implements [driver.Storage].
func (s *store) List(_ context.Context, prefix string) ([]string, error) {
	keys := []string{}
	for key := range maps.Keys(s.data) {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	return keys, nil
}

// Put implements [driver.Storage].
func (s *store) Put(_ context.Context, key string, value []byte) error {
	if _, err := fmt.Fprintf(s.f, "%s:%x\n", key, value); err != nil {
		return fmt.Errorf("write %s: %w", key, err)
	}
	if err := s.f.Sync(); err != nil {
		return fmt.Errorf("sync: %w", err)
	}
	s.data[key] = bytes.Clone(value)
	return nil
}

func (s *store) close() error {
	if err := s.f.Close(); err != nil {
		return fmt.Errorf("close: %w", err)
	}
	return nil
}
