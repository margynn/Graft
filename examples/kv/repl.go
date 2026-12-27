package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/margynn/graft/core"
)

// handler runs one command; args are the words after its name.
type handler func(ctx context.Context, args []string) error

// errExit stops Run.
var errExit = errors.New("exit")

type repl struct {
	c    *cluster
	out  io.Writer
	cmds map[string]handler // "<group> <verb>" or "<verb>"
}

func newREPL(c *cluster, out io.Writer) *repl {
	r := &repl{c: c, out: out, cmds: nil}
	r.cmds = map[string]handler{
		"kv put":    r.kvPut,
		"kv delete": r.kvDelete,
		"kv get":    r.kvGet,
		"kv list":   r.kvList,

		"node kill":    r.onNode(r.c.Kill),
		"node restart": r.onNode(func(id core.NodeID) error { return r.c.Restart(id, false) }),
		"node status":  r.onNode(r.printStatus),
		"node data":    r.onNode(r.printData),
		"node log":     r.nodeLog,

		"cluster status":   r.forAll(r.printStatus),
		"cluster diff":     r.clusterDiff,
		"cluster transfer": r.clusterTransfer,
		"cluster seed":     r.clusterSeed,
		"cluster add":      r.clusterAddMember,
		"cluster remove":   r.clusterRemoveMember,

		"help": r.help,
		"exit": exit,
	}
	return r
}

// Run reads one command per line until EOF or exit.
func (r *repl) Run(in io.Reader) {
	s := bufio.NewScanner(in)
	for fmt.Fprint(r.out, "> "); s.Scan(); fmt.Fprint(r.out, "> ") {
		err := r.exec(strings.Fields(s.Text()))
		if errors.Is(err, errExit) {
			return
		}
		if err != nil {
			fmt.Fprintln(r.out, "error:", err)
		}
	}
	if err := s.Err(); err != nil {
		fmt.Fprintln(r.out, "read:", err)
	}
}

// exec matches a two-word command first, then a one-word one.
func (r *repl) exec(words []string) error {
	if len(words) == 0 {
		return nil
	}
	name, args := words[0], words[1:]
	if len(words) > 1 && r.cmds[words[0]+" "+words[1]] != nil {
		name, args = words[0]+" "+words[1], words[2:]
	}
	h, ok := r.cmds[name]
	if !ok {
		return fmt.Errorf("unknown command %q (try help)", name)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return h(ctx, args)
}

// --- combinators ---

// onNode adapts fn to "<cmd> <id>".
func (r *repl) onNode(fn func(core.NodeID) error) handler {
	return func(_ context.Context, args []string) error {
		if len(args) != 1 {
			return errors.New("usage: <cmd> <id>")
		}
		id, err := parseID(args[0])
		if err != nil {
			return err
		}
		return fn(id)
	}
}

// forAll runs fn on every node.
func (r *repl) forAll(fn func(core.NodeID) error) handler {
	return func(context.Context, []string) error {
		var errs []error
		for _, id := range r.c.peers {
			errs = append(errs, fn(id))
		}
		return errors.Join(errs...)
	}
}

func parseID(s string) (core.NodeID, error) {
	id, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid node id %q: %w", s, err)
	}
	return core.NodeID(id), nil
}

// nodeOr parses args[i] as a node id, defaulting to the leader.
func (r *repl) nodeOr(args []string, i int) (core.NodeID, error) {
	if i < len(args) {
		return parseID(args[i])
	}
	if id := r.c.Leader(); id != core.None {
		return id, nil
	}
	return 0, errors.New("no leader: pass a node id")
}

// propose runs cmd on the leader and prints the previous value. cmd gets a fresh ID;
// Execute's retries resend the same bytes, so the state machine dedups them.
func (r *repl) propose(ctx context.Context, cmd command) error {
	old, err := r.c.Execute(ctx, cmd.encode())
	if err == nil {
		fmt.Fprintf(r.out, "old=%q\n", old)
	}
	return err
}

// --- kv ---

// kvPut: kv put <key> <value>.
func (r *repl) kvPut(ctx context.Context, args []string) error {
	if len(args) != 2 {
		return errors.New("usage: kv put <key> <value>")
	}
	cmd := command{
		ID:    rand.Text()[:6],
		Op:    "put",
		Key:   args[0],
		Value: []byte(args[1]),
	}
	return r.propose(ctx, cmd)
}

// kvDelete: kv delete <key>.
func (r *repl) kvDelete(ctx context.Context, args []string) error {
	if len(args) != 1 {
		return errors.New("usage: kv delete <key>")
	}
	cmd := command{
		ID:  rand.Text()[:6],
		Op:  "delete",
		Key: args[0],
	}
	return r.propose(ctx, cmd)
}

// kvGet: kv get <key> [node].
func (r *repl) kvGet(_ context.Context, args []string) error {
	if len(args) < 1 || len(args) > 2 {
		return errors.New("usage: kv get <key> [node]")
	}
	id, err := r.nodeOr(args, 1)
	if err != nil {
		return err
	}
	s, err := r.c.Data(id)
	if err != nil {
		return err
	}
	v, ok := s.Data[args[0]]
	if !ok {
		return fmt.Errorf("key %q not found on node %d", args[0], id)
	}
	fmt.Fprintf(r.out, "%q\n", v)
	return nil
}

// kvList: kv list [node].
func (r *repl) kvList(_ context.Context, args []string) error {
	if len(args) > 1 {
		return errors.New("usage: kv list [node]")
	}
	id, err := r.nodeOr(args, 0)
	if err != nil {
		return err
	}
	return r.printData(id)
}

// --- node ---

func (r *repl) printStatus(id core.NodeID) error {
	if s, up := r.c.Status(id); up {
		fmt.Fprintf(r.out, "%+v\n", s)
	} else {
		fmt.Fprintf(r.out, "{ID:%d down}\n", id)
	}
	return nil
}

func (r *repl) printData(id core.NodeID) error {
	s, err := r.c.Data(id)
	if err != nil {
		return err
	}
	fmt.Fprintf(r.out, "node %d index=%d\n", id, s.Index)
	for _, k := range slices.Sorted(maps.Keys(s.Data)) {
		fmt.Fprintf(r.out, "  %s=%q\n", k, s.Data[k])
	}
	return nil
}

// nodeLog: node log <id>.
func (r *repl) nodeLog(ctx context.Context, args []string) error {
	return r.onNode(func(id core.NodeID) error {
		segs, err := r.c.Segments(ctx, id)
		for i, seg := range segs {
			fmt.Fprintf(r.out, "#%d term=%d voted=%d", i, seg.Term, seg.VotedFor)
			for _, e := range seg.Entries {
				fmt.Fprintf(r.out, " [%s]", entryString(e))
			}
			fmt.Fprintln(r.out)
		}
		return err
	})(ctx, args)
}

// entryString shows a proposed command decoded; the core only knows its size.
func entryString(e core.Entry) string {
	switch en := e.Content.(type) {
	case core.EntryNoop:
		return fmt.Sprintf("%d@%d [noop]", e.Index, e.Term)
	case core.EntryPropose:
		var cmd command
		if json.Unmarshal(en.Data, &cmd) == nil {
			return fmt.Sprintf(
				"%d@%d [command] %s %s %s=%q",
				e.Index,
				e.Term,
				cmd.ID,
				cmd.Op,
				cmd.Key,
				cmd.Value,
			)
		}
	case core.EntryConfig:
		return fmt.Sprintf(
			"%d@%d [config] voters=%v learners=%v",
			e.Index,
			e.Term,
			en.Config.Voters,
			en.Config.Learners,
		)
	}
	panic("unreachable")
}

// --- cluster ---

// clusterLeader: cluster leader.
func (r *repl) clusterLeader(context.Context, []string) error {
	fmt.Fprintln(r.out, r.c.Leader()) // core.None if no leader
	return nil
}

// clusterDiff: cluster diff. Compares every node's data to the leader's (or first node's).
func (r *repl) clusterDiff(context.Context, []string) error {
	refID := r.c.Leader()
	if refID == core.None {
		refID = r.c.peers[0]
	}
	ref, err := r.c.Data(refID)
	if err != nil {
		return err
	}
	for _, id := range r.c.peers {
		if id == refID {
			continue
		}
		s, err := r.c.Data(id)
		if err != nil {
			return err
		}
		same := maps.EqualFunc(ref.Data, s.Data, bytes.Equal)
		fmt.Fprintf(r.out, "node %d vs %d: same=%t index=%d/%d\n",
			id, refID, same, s.Index, ref.Index)
	}
	return nil
}

// clusterTransfer: cluster transfer <id>.
func (r *repl) clusterTransfer(ctx context.Context, args []string) error {
	if len(args) != 1 {
		return errors.New("usage: cluster transfer <id>")
	}
	to, err := parseID(args[0])
	if err != nil {
		return err
	}
	if err := r.c.Transfer(ctx, to); err != nil {
		return err
	}
	fmt.Fprintf(r.out, "leader=%d\n", to)
	return nil
}

// clusterSeed: cluster seed [count] (default 10).
func (r *repl) clusterSeed(ctx context.Context, args []string) error {
	n := 10
	if len(args) > 1 {
		return errors.New("usage: cluster seed [count]")
	}
	if len(args) == 1 {
		var err error
		n, err = strconv.Atoi(args[0])
		if err != nil || n <= 0 {
			return fmt.Errorf("invalid count %q", args[0])
		}
	}
	for i := range n {
		if err := r.kvPut(ctx, []string{fmt.Sprintf("key-%d", i), rand.Text()[:6]}); err != nil {
			return err
		}
	}
	return nil
}

func (r *repl) clusterAddMember(ctx context.Context, _ []string) error {
	if _, err := r.c.Add(ctx); err != nil {
		return err
	}
	return nil
}

func (r *repl) clusterRemoveMember(ctx context.Context, args []string) error {
	if len(args) != 1 {
		return errors.New("usage: cluster remove <id>")
	}
	id, err := parseID(args[0])
	if err != nil {
		return err
	}
	return r.c.Remove(ctx, id)
}

// --- repl ---

// help: help.
func (r *repl) help(context.Context, []string) error {
	for _, name := range slices.Sorted(maps.Keys(r.cmds)) {
		fmt.Fprintln(r.out, name)
	}
	return nil
}

func exit(context.Context, []string) error { return errExit }
