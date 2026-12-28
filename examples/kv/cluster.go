package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/margynn/graft/core"
	"github.com/margynn/graft/driver"
)

var errNodeDown = errors.New("node down")

// cluster runs every node in this process. A node keeps its address and files across
// Kill/Restart; only its driver changes.
type cluster struct {
	dir       string
	peers     []core.NodeID
	nextID    core.NodeID
	transport *transport

	mu      sync.Mutex
	drivers map[core.NodeID]*driver.D // nil while down
}

// Layout: <dir>/<id>/log/ holds the journal, <dir>/<id>/fsm.json the state machine.
func (c *cluster) logDir(id core.NodeID) string {
	return filepath.Join(c.dir, strconv.FormatUint(uint64(id), 10), "log")
}

func (c *cluster) fsmPath(id core.NodeID) string {
	return filepath.Join(c.dir, strconv.FormatUint(uint64(id), 10), "fsm.json")
}

func discoverPeers(dir string) []core.NodeID {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var ids []core.NodeID
	for _, e := range entries {
		if id, err := strconv.ParseUint(e.Name(), 10, 64); e.IsDir() && err == nil {
			ids = append(ids, core.NodeID(id))
		}
	}
	slices.Sort(ids)
	return ids
}

func newCluster(dir string) (*cluster, error) {
	peers := discoverPeers(dir)
	bootstrap := len(peers) == 0
	if bootstrap {
		peers = []core.NodeID{1}
	}
	c := &cluster{
		dir:       dir,
		peers:     peers,
		nextID:    slices.Max(peers) + 1,
		transport: newTransport(),
		mu:        sync.Mutex{},
		drivers:   map[core.NodeID]*driver.D{},
	}
	for _, id := range c.peers {
		if err := c.Restart(id, bootstrap); err != nil {
			return nil, errors.Join(err, c.Close())
		}
	}
	return c, nil
}

// Close stops every driver and HTTP server.
func (c *cluster) Close() error {
	var errs []error
	for _, id := range c.peers {
		if err := c.Kill(id); !errors.Is(err, errNodeDown) {
			errs = append(errs, err)
		}
	}
	errs = append(errs, c.transport.Close())
	return errors.Join(errs...)
}

// Kill stops node id; its files are kept for Restart.
func (c *cluster) Kill(id core.NodeID) error {
	c.mu.Lock()
	d := c.drivers[id]
	delete(c.drivers, id)
	c.mu.Unlock()
	if d == nil {
		return fmt.Errorf("kill %d: %w", id, errNodeDown)
	}
	return d.Stop()
}

// Restart starts node id from its files. No-op if it is up.
func (c *cluster) Restart(id core.NodeID, bootstrap bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.drivers[id] != nil {
		return nil
	}
	if err := c.transport.listen(id, func() *driver.D { return c.driver(id) }); err != nil {
		return err
	}
	store, err := newStore(c.logDir(id))
	if err != nil {
		return err
	}
	machine, err := newStateMachine(c.fsmPath(id), filepath.Join(c.dir, "snapshots"))
	if err != nil {
		return err
	}
	opts := []driver.Option{
		driver.WithLogger(slog.Default()),
		driver.WithSnapshotThreshold(4096),
		driver.WithSnapshotter(machine),
	}
	if bootstrap {
		opts = append(opts, driver.WithBootstrap())
	}
	d, err := driver.New(
		id,
		store,
		c.transport,
		machine,
		opts...,
	)
	if err != nil {
		return fmt.Errorf("restart %d: %w", id, err)
	}
	c.drivers[id] = d
	return nil
}

// Status returns node id's status; false if it is down.
func (c *cluster) Status(id core.NodeID) (core.Status, bool) {
	d := c.driver(id)
	if d == nil {
		var none core.Status
		return none, false
	}
	return d.Status(), true
}

// Leader returns the running node that leads in the highest term (core.None if none).
// A partitioned old leader may still claim a lower term: the highest one wins.
func (c *cluster) Leader() core.NodeID {
	leader, term := core.None, core.Term(0)
	for _, id := range c.peers {
		if s, ok := c.Status(id); ok && s.Role == core.RoleLeader && s.Term >= term {
			leader, term = id, s.Term
		}
	}
	return leader
}

// onLeader retries fn on the current leader while errors are retryable
// (NotLeaderError, ErrProposalLost, node down) until ctx is done.
func (c *cluster) onLeader(ctx context.Context, fn func(*driver.D) error) error {
	for {
		d := c.driver(c.Leader())
		var err error
		if d == nil {
			err = errNodeDown
		} else {
			err = fn(d)
		}
		if err == nil {
			return nil
		}
		var nl *driver.NotLeaderError
		if !errors.As(err, &nl) &&
			!errors.Is(err, driver.ErrProposalLost) &&
			!errors.Is(err, errNodeDown) {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

// Execute runs cmd on the leader, retrying on NotLeaderError, ErrProposalLost, or node down.
func (c *cluster) Execute(ctx context.Context, cmd []byte) ([]byte, error) {
	var out []byte
	err := c.onLeader(ctx, func(d *driver.D) error {
		p, err := d.Propose(ctx, cmd)
		if err != nil {
			return err
		}
		out, err = p.Wait(ctx)
		return err
	})
	return out, err
}

// ExecuteOn runs cmd on node id, without redirection.
func (c *cluster) ExecuteOn(ctx context.Context, id core.NodeID, cmd []byte) ([]byte, error) {
	d := c.driver(id)
	if d == nil {
		return nil, fmt.Errorf("node %d: %w", id, errNodeDown)
	}
	p, err := d.Propose(ctx, cmd)
	if err != nil {
		return nil, err
	}
	return p.Wait(ctx)
}

// Transfer asks the leader to hand over to to, then waits until to leads or ctx is done.
func (c *cluster) Transfer(ctx context.Context, to core.NodeID) error {
	for {
		if c.Leader() == to {
			return nil
		}
		if d := c.driver(c.Leader()); d != nil {
			if err := d.Transfer(ctx, to); err != nil {
				return err
			}
		}
		if ctx.Err() != nil {
			return fmt.Errorf("transfer to %d: %w", to, ctx.Err())
		}
	}
}

// Add starts a new node and adds it to the cluster via the leader.
func (c *cluster) Add(ctx context.Context) (core.NodeID, error) {
	id := c.nextID
	c.nextID++
	c.peers = append(c.peers, id)
	if err := c.Restart(id, false); err != nil {
		return core.None, err
	}
	err := c.onLeader(ctx, func(d *driver.D) error {
		p, err := d.AddMember(ctx, id)
		if err != nil {
			return err
		}
		_, err = p.Wait(ctx)
		return err
	})
	return id, err
}

// Remove removes node id from the cluster via the leader, stops it, and deletes its data.
func (c *cluster) Remove(ctx context.Context, id core.NodeID) error {
	err := c.onLeader(ctx, func(d *driver.D) error {
		p, err := d.RemoveMember(ctx, id)
		if err != nil {
			return err
		}
		_, err = p.Wait(ctx)
		return err
	})
	if err != nil {
		return err
	}
	if err := c.Kill(id); err != nil && !errors.Is(err, errNodeDown) {
		return err
	}
	c.peers = slices.DeleteFunc(c.peers, func(p core.NodeID) bool { return p == id })
	return os.RemoveAll(filepath.Join(c.dir, strconv.FormatUint(uint64(id), 10)))
}

// Data reads node id's state machine from disk (works while it is down).
func (c *cluster) Data(id core.NodeID) (*stateMachine, error) {
	return newStateMachine(c.fsmPath(id), filepath.Join(c.dir, "snapshots"))
}

// Segments reads node id's journal segments from disk, in order (works while it is down).
func (c *cluster) Segments(ctx context.Context, id core.NodeID) ([]core.Persist, error) {
	store, err := newStore(c.logDir(id))
	if err != nil {
		return nil, err
	}
	keys, err := store.List(ctx) // driver's segment prefix
	if err != nil {
		return nil, err
	}
	slices.Sort(keys) // fixed-width hex: lexical = numeric
	segs := make([]core.Persist, 0, len(keys))
	for _, key := range keys {
		if !strings.Contains(key, "seg_") {
			continue
		}
		b, err := store.Get(ctx, key)
		if err != nil {
			return nil, err
		}
		seg, err := driver.DecodeSegment(b)
		if err != nil {
			return nil, fmt.Errorf("segment %s: %w", key, err)
		}
		segs = append(segs, seg)
	}
	return segs, nil
}

func (c *cluster) driver(id core.NodeID) *driver.D {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.drivers[id]
}
