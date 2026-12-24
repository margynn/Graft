package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/margynn/graft/driver"
)

// store keeps one file per key in dir, hex-encoded text (inspectable with cat). Put is
// atomic and durable (see writeAtomic).
type store struct {
	dir string
}

var _ driver.Storage = (*store)(nil)

func newStore(dir string) (*store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir %s: %w", dir, err)
	}
	return &store{dir: dir}, nil
}

// file maps a key to its file: "seg/0001" -> "seg%2F0001".
func (s *store) file(key string) string {
	return filepath.Join(s.dir, url.PathEscape(key))
}

// Get implements [driver.Storage].
func (s *store) Get(_ context.Context, key string) ([]byte, error) {
	b, err := os.ReadFile(s.file(key))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil // absent, as driver.Storage requires
	}
	if err != nil {
		return nil, fmt.Errorf("get %s: %w", key, err)
	}
	value, err := hex.DecodeString(string(bytes.TrimSpace(b)))
	if err != nil {
		return nil, fmt.Errorf("get %s: decode: %w", key, err)
	}
	return value, nil
}

// List implements [driver.Storage].
func (s *store) List(_ context.Context) ([]string, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", s.dir, err)
	}
	keys := []string{}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".tmp") {
			continue // left by a crash mid-Put
		}
		key, err := url.PathUnescape(e.Name())
		if err != nil {
			return nil, fmt.Errorf("list %s: %w", e.Name(), err)
		}
		keys = append(keys, key)
	}
	return keys, nil
}

// Put implements [driver.Storage].
func (s *store) Put(_ context.Context, key string, value []byte) error {
	return writeAtomic(s.file(key), []byte(hex.EncodeToString(value)+"\n"))
}

// Delete implements [driver.Storage].
func (s *store) Delete(ctx context.Context, key string) error {
	err := os.Remove(s.file(key))
	if err == nil || errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return fmt.Errorf("delete: %w", err)
}

// writeAtomic writes a temp file, syncs it, then renames it over path: rename is atomic,
// so path is always the old content or the new one, never a mix.
func writeAtomic(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.tmp")
	if err != nil {
		return fmt.Errorf("create temp for %s: %w", path, err)
	}
	tmp := f.Name()
	renamed := false
	defer func() {
		if !renamed {
			_ = os.Remove(tmp)
		}
	}()
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return fmt.Errorf("write %s: %w", tmp, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("sync %s: %w", tmp, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("rename %s: %w", tmp, err)
	}
	renamed = true
	return nil
}
