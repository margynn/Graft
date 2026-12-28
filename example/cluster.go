package main

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"time"

	"github.com/margynn/graft/core"
	"github.com/margynn/graft/driver"
)

type cluster struct {
	dir       string
	transport *memTransport
	nodes     map[core.NodeID]*driver.D
	stores    map[core.NodeID]*kvStore
}

func newCluster(dir string) *cluster {
	return &cluster{
		dir:       dir,
		transport: newMemTransport(),
		nodes:     make(map[core.NodeID]*driver.D),
		stores:    make(map[core.NodeID]*kvStore),
	}
}

func (c *cluster) startNode(id core.NodeID, bootstrap bool) error {
	if _, exists := c.nodes[id]; exists {
		return fmt.Errorf("node %d already running", id)
	}
	storage, err := driver.NewFSStorage(filepath.Join(c.dir, fmt.Sprintf("node-%d", id)))
	if err != nil {
		return err
	}
	kv := newKVStore(c.dir, id)
	opts := []driver.Option{
		driver.WithSnapshotter(kv),
		driver.WithSnapshotThreshold(1024),
	}
	if bootstrap {
		opts = append(opts, driver.WithBootstrap())
	}
	d, err := driver.New(id, storage, c.transport, kv, opts...)
	if err != nil {
		return err
	}
	c.nodes[id] = d
	c.stores[id] = kv
	c.transport.register(id, d)
	return nil
}

func (c *cluster) stopAll() {
	for id, d := range c.nodes {
		c.transport.unregister(id)
		_ = d.Stop()
	}
}

func (c *cluster) leader() (core.NodeID, *driver.D, error) {
	for id, d := range c.nodes {
		if d.Status().Role == core.RoleLeader {
			return id, d, nil
		}
	}
	return core.None, nil, errors.New("no leader")
}

func (c *cluster) waitLeader(ctx context.Context) (core.NodeID, error) {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if id, _, err := c.leader(); err == nil {
			return id, nil
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return core.None, fmt.Errorf("wait leader: %w", ctx.Err())
		}
	}
}

func (c *cluster) Set(ctx context.Context, key, value string) (string, error) {
	_, d, err := c.leader()
	if err != nil {
		return "", err
	}
	p, err := d.Propose(ctx, []byte(key+"="+value))
	if err != nil {
		return "", err
	}
	prev, err := p.Wait(ctx)
	return string(prev), err
}

func (c *cluster) Get(ctx context.Context, key string) (string, bool, error) {
	id, d, err := c.leader()
	if err != nil {
		return "", false, err
	}
	if err := d.ReadIndex(ctx); err != nil {
		return "", false, err
	}
	v, ok := c.stores[id].Get(key)
	return v, ok, nil
}

func (c *cluster) Status() []string {
	ids := make([]core.NodeID, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	lines := make([]string, 0, len(ids))
	for _, id := range ids {
		s := c.nodes[id].Status()
		lines = append(lines, fmt.Sprintf(
			"node %d: role=%-9s term=%d commit=%d voters=%v learners=%v",
			s.ID, s.Role, s.Term, s.Commit, s.Config.Voters, s.Config.Learners,
		))
	}
	return lines
}

func (c *cluster) StopNode(id uint64) error {
	nid := core.NodeID(id)
	d, ok := c.nodes[nid]
	if !ok {
		return fmt.Errorf("node %d not running", id)
	}
	c.transport.unregister(nid)
	delete(c.nodes, nid)
	return d.Stop()
}

func (c *cluster) StartNode(id uint64) error {
	return c.startNode(core.NodeID(id), false)
}

func (c *cluster) AddNode(ctx context.Context, id uint64) error {
	nid := core.NodeID(id)
	if err := c.startNode(nid, false); err != nil {
		return err
	}
	_, d, err := c.leader()
	if err != nil {
		return err
	}
	p, err := d.AddMember(ctx, nid)
	if err != nil {
		return err
	}
	_, err = p.Wait(ctx)
	return err
}

func (c *cluster) RemoveNode(ctx context.Context, id uint64) error {
	_, d, err := c.leader()
	if err != nil {
		return err
	}
	p, err := d.RemoveMember(ctx, core.NodeID(id))
	if err != nil {
		return err
	}
	_, err = p.Wait(ctx)
	return err
}

func (c *cluster) Transfer(ctx context.Context, id uint64) error {
	_, d, err := c.leader()
	if err != nil {
		return err
	}
	return d.Transfer(ctx, core.NodeID(id))
}

func (c *cluster) Data(id uint64) (map[string]string, error) {
	nid := core.NodeID(id)
	if nid == core.None {
		var err error
		if nid, _, err = c.leader(); err != nil {
			return nil, err
		}
	}
	kv, ok := c.stores[nid]
	if !ok {
		return nil, fmt.Errorf("node %d not found", nid)
	}
	return kv.All(), nil
}

func (c *cluster) Log(ctx context.Context, id uint64) ([]string, error) {
	storage, err := driver.NewFSStorage(filepath.Join(c.dir, fmt.Sprintf("node-%d", id)))
	if err != nil {
		return nil, err
	}
	keys, err := storage.List(ctx)
	if err != nil {
		return nil, err
	}
	slices.Sort(keys)
	var lines []string
	for _, k := range keys {
		b, err := storage.Get(ctx, k)
		if err != nil {
			return nil, err
		}
		seg, err := driver.DecodeSegment(b)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", k, err)
		}
		lines = append(lines, fmt.Sprintf(
			"%s: term=%d votedFor=%d snap=%d entries=%d",
			k, seg.Term, seg.VotedFor, seg.SnapshotIndex, len(seg.Entries),
		))
	}
	return lines, nil
}
