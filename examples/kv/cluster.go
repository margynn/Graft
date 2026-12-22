package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"

	graft "github.com/margynn/graft/core"
	"github.com/margynn/graft/driver"
)

var errNodeDown = errors.New("node down")

// cluster runs every node in this process. A node keeps its address and files across
// Kill/Restart; only its driver changes.
type cluster struct {
	dir       string
	peers     []graft.NodeID // sorted
	transport *transport
	servers   []*http.Server
	served    sync.WaitGroup

	mu      sync.Mutex
	drivers map[graft.NodeID]*driver.D // nil while down
}

// Layout: <dir>/<id>/log/ holds the journal, <dir>/<id>/fsm.json the state machine.
func (c *cluster) logDir(id graft.NodeID) string {
	return filepath.Join(c.dir, strconv.FormatUint(uint64(id), 10), "log")
}

func (c *cluster) fsmPath(id graft.NodeID) string {
	return filepath.Join(c.dir, strconv.FormatUint(uint64(id), 10), "fsm.json")
}

// newCluster starts peers, with every node file under dir.
func newCluster(dir string, peers []graft.NodeID) (*cluster, error) {
	t, err := newTransport(peers)
	if err != nil {
		return nil, err
	}
	c := &cluster{
		dir:       dir,
		peers:     slices.Sorted(slices.Values(peers)),
		transport: t,
		servers:   nil,
		served:    sync.WaitGroup{},
		mu:        sync.Mutex{},
		drivers:   map[graft.NodeID]*driver.D{},
	}
	for _, id := range c.peers {
		srv, ln, err := t.server(id, func() *driver.D { return c.driver(id) })
		if err != nil {
			return nil, errors.Join(err, c.Close())
		}
		c.servers = append(c.servers, srv)
		c.served.Go(func() {
			if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
				slog.Error("serve", slog.Any("node", id), slog.Any("err", err))
			}
		})
	}
	for _, id := range c.peers {
		if err := c.Restart(id); err != nil {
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
	for _, srv := range c.servers {
		errs = append(errs, srv.Close())
	}
	c.served.Wait()
	return errors.Join(errs...)
}

// Kill stops node id; its files are kept for Restart.
func (c *cluster) Kill(id graft.NodeID) error {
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
func (c *cluster) Restart(id graft.NodeID) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.drivers[id] != nil {
		return nil
	}
	store, err := newStore(c.logDir(id))
	if err != nil {
		return err
	}
	machine, err := newStateMachine(c.fsmPath(id))
	if err != nil {
		return err
	}
	d, err := driver.New(id, c.peers, store, c.transport, machine,
		driver.WithLogger(slog.Default()))
	if err != nil {
		return fmt.Errorf("restart %d: %w", id, err)
	}
	c.drivers[id] = d
	return nil
}

// Status returns node id's status; false if it is down.
func (c *cluster) Status(id graft.NodeID) (graft.Status, bool) {
	d := c.driver(id)
	if d == nil {
		var none graft.Status
		return none, false
	}
	return d.Status(), true
}

// Leader returns the running node that leads in the highest term (graft.None if none).
// A partitioned old leader may still claim a lower term: the highest one wins.
func (c *cluster) Leader() graft.NodeID {
	leader, term := graft.None, graft.Term(0)
	for _, id := range c.peers {
		if s, ok := c.Status(id); ok && s.Role == graft.RoleLeader && s.Term >= term {
			leader, term = id, s.Term
		}
	}
	return leader
}

// Execute runs cmd on the leader, following NotLeaderError hints, until ctx is done. It
// retries only what is safe to retry (NotLeaderError, ErrProposalLost, node down).
func (c *cluster) Execute(ctx context.Context, cmd []byte) ([]byte, error) {
	target := c.Leader()
	for i := 0; ; i++ {
		if target == graft.None {
			target = c.peers[i%len(c.peers)] // leader unknown: try the next node
		}
		out, err := c.ExecuteOn(ctx, target, cmd)
		var nl *driver.NotLeaderError
		switch {
		case err == nil:
			return out, nil
		case errors.As(err, &nl) && nl.Leader != graft.None && nl.Leader != target:
			target = nl.Leader // redirect now
			continue
		case errors.As(err, &nl), errors.Is(err, driver.ErrProposalLost),
			errors.Is(err, errNodeDown):
			target = c.Leader()
		default:
			return nil, err // outcome unknown: do not retry
		}
		select { // election running: back off
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
			return nil, fmt.Errorf("execute: %w", ctx.Err())
		}
	}
}

// ExecuteOn runs cmd on node id, without redirection.
func (c *cluster) ExecuteOn(ctx context.Context, id graft.NodeID, cmd []byte) ([]byte, error) {
	d := c.driver(id)
	if d == nil {
		return nil, fmt.Errorf("node %d: %w", id, errNodeDown)
	}
	return d.Execute(ctx, cmd)
}

// Transfer asks the leader to hand over to to, then waits until to leads or ctx is done.
func (c *cluster) Transfer(ctx context.Context, to graft.NodeID) error {
	for {
		if c.Leader() == to {
			return nil
		}
		if from := c.Leader(); from != graft.None {
			if d := c.driver(from); d != nil {
				if err := d.Transfer(ctx, to); err != nil {
					return err
				}
			}
		}
		select { // transfer or election running: back off, then re-check
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
			return fmt.Errorf("transfer to %d: %w", to, ctx.Err())
		}
	}
}

// Data reads node id's state machine from disk (works while it is down).
func (c *cluster) Data(id graft.NodeID) (*stateMachine, error) {
	return newStateMachine(c.fsmPath(id))
}

// Segments reads node id's journal segments from disk, in order (works while it is down).
func (c *cluster) Segments(ctx context.Context, id graft.NodeID) ([]graft.Persist, error) {
	store, err := newStore(c.logDir(id))
	if err != nil {
		return nil, err
	}
	keys, err := store.List(ctx, "seg_") // driver's segment prefix
	if err != nil {
		return nil, err
	}
	slices.Sort(keys) // fixed-width hex: lexical = numeric
	segs := make([]graft.Persist, 0, len(keys))
	for _, key := range keys {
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

func (c *cluster) driver(id graft.NodeID) *driver.D {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.drivers[id]
}
