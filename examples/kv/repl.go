package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/margynn/graft"
)

// handler runs one command; args are the words after its name.
type handler func(ctx context.Context, args []string) error

type repl struct {
	c    *cluster
	out  io.Writer
	cmds map[string]handler // "<group> <verb>"
}

func newREPL(c *cluster, out io.Writer) *repl {
	r := &repl{c: c, out: out, cmds: nil}
	r.cmds = map[string]handler{
		"kv put":         r.kvPut,
		"cluster status": r.clusterStatus,
		"node log":       r.nodeLog,
	}
	return r
}

// Run reads one command per line until EOF.
func (r *repl) Run(in io.Reader) {
	s := bufio.NewScanner(in)
	for fmt.Fprint(r.out, "> "); s.Scan(); fmt.Fprint(r.out, "> ") {
		if err := r.exec(strings.Fields(s.Text())); err != nil {
			fmt.Fprintln(r.out, "error:", err)
		}
	}
}

func (r *repl) exec(words []string) error {
	if len(words) < 2 {
		return nil
	}
	h, ok := r.cmds[words[0]+" "+words[1]]
	if !ok {
		return fmt.Errorf("unknown command %q", strings.Join(words[:2], " "))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return h(ctx, words[2:])
}

// kvPut: kv put <key> <value>.
func (r *repl) kvPut(ctx context.Context, args []string) error {
	if len(args) != 2 {
		return fmt.Errorf("usage: kv put <key> <value>")
	}
	cmd := command{Op: "put", Key: args[0], Value: []byte(args[1])}
	_, err := r.c.Execute(ctx, cmd.encode())
	return err
}

// clusterStatus: cluster status.
func (r *repl) clusterStatus(context.Context, []string) error {
	for _, id := range r.c.peers {
		if s, up := r.c.Status(id); up {
			fmt.Fprintf(r.out, "%+v\n", s)
		} else {
			fmt.Fprintf(r.out, "{ID:%d down}\n", id)
		}
	}
	return nil
}

// nodeLog: node log <id>.
func (r *repl) nodeLog(ctx context.Context, args []string) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: node log <id>")
	}
	id, err := strconv.ParseUint(args[0], 10, 64)
	if err != nil {
		return fmt.Errorf("invalid node id %q: %w", args[0], err)
	}
	segs, err := r.c.Segments(ctx, graft.NodeID(id))
	for i, seg := range segs {
		fmt.Fprintf(r.out, "#%d term=%d voted=%d", i, seg.Term, seg.VotedFor)
		for _, e := range seg.Entries {
			fmt.Fprintf(r.out, " [%s]", entryString(e))
		}
		fmt.Fprintln(r.out)
	}
	return err
}

// entryString shows a proposed command decoded; the core only knows its size.
func entryString(e graft.Entry) string {
	var cmd command
	if p, ok := e.Content.(graft.EntryPropose); ok && json.Unmarshal(p.Data, &cmd) == nil {
		return fmt.Sprintf("%d@%d %s %s=%q", e.Index, e.Term, cmd.Op, cmd.Key, cmd.Value)
	}
	return e.String()
}
