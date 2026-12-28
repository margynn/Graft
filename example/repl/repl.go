package repl

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Cluster is the minimal surface the REPL needs to drive a KV Raft cluster.
type Cluster interface {
	Set(ctx context.Context, key, value string) (prev string, err error)
	Get(ctx context.Context, key string) (value string, ok bool, err error)
	Status() []string
	StopNode(id uint64) error
	StartNode(id uint64) error
	AddNode(ctx context.Context, id uint64) error
	RemoveNode(ctx context.Context, id uint64) error
	Transfer(ctx context.Context, id uint64) error
	Data(id uint64) (map[string]string, error)
	Log(ctx context.Context, id uint64) ([]string, error)
}

const cmdTimeout = 5 * time.Second

// Run reads commands line by line from in until EOF, "quit", or ctx cancellation.
func Run(ctx context.Context, c Cluster, in io.Reader, out io.Writer) {
	fmt.Fprintln(out, "graft kv repl — type 'help' for commands")
	scanner := bufio.NewScanner(in)
	for {
		fmt.Fprint(out, "> ")
		if !scanner.Scan() {
			return
		}
		fields := strings.Fields(scanner.Text())
		if len(fields) == 0 {
			continue
		}
		if fields[0] == "quit" || fields[0] == "exit" {
			return
		}
		dispatch(ctx, c, fields, out)
	}
}

func dispatch(ctx context.Context, c Cluster, args []string, out io.Writer) {
	cmdCtx, cancel := context.WithTimeout(ctx, cmdTimeout)
	defer cancel()

	handlers := map[string]func(context.Context, Cluster, []string, io.Writer){
		"help":   cmdHelp,
		"set":    cmdSet,
		"get":    cmdGet,
		"status": cmdStatus,
		"stop": cmdNodeOp(func(_ context.Context, c Cluster, id uint64) error {
			return c.StopNode(id)
		}),
		"start": cmdNodeOp(func(_ context.Context, c Cluster, id uint64) error {
			return c.StartNode(id)
		}),
		"add": cmdNodeOp(func(ctx context.Context, c Cluster, id uint64) error {
			return c.AddNode(ctx, id)
		}),
		"remove": cmdNodeOp(func(ctx context.Context, c Cluster, id uint64) error {
			return c.RemoveNode(ctx, id)
		}),
		"transfer": cmdNodeOp(func(ctx context.Context, c Cluster, id uint64) error {
			return c.Transfer(ctx, id)
		}),
		"data": cmdData,
		"log":  cmdLog,
		"seed": cmdSeed,
	}
	fn, ok := handlers[args[0]]
	if !ok {
		fmt.Fprintf(out, "unknown command %q (try 'help')\n", args[0])
		return
	}
	fn(cmdCtx, c, args, out)
}

func cmdHelp(_ context.Context, _ Cluster, _ []string, out io.Writer) {
	fmt.Fprintln(out, "commands:")
	fmt.Fprintln(out, "  set <key> <value>  write key on leader (Propose + Wait)")
	fmt.Fprintln(out, "  get <key>          linearizable read on leader (ReadIndex + Get)")
	fmt.Fprintln(out, "  status             show all nodes")
	fmt.Fprintln(out, "  stop <id>          stop a node")
	fmt.Fprintln(out, "  start <id>         restart a stopped node")
	fmt.Fprintln(out, "  add <id>           start and add a new node")
	fmt.Fprintln(out, "  remove <id>        remove a node from the cluster")
	fmt.Fprintln(out, "  transfer <id>      transfer leadership to node")
	fmt.Fprintln(out, "  data [id]          show KV data on node (default: leader)")
	fmt.Fprintln(out, "  log <id>           inspect persisted segments of node")
	fmt.Fprintln(out, "  seed <n>           write n sample keys")
	fmt.Fprintln(out, "  quit               exit")
}

func cmdSet(ctx context.Context, c Cluster, args []string, out io.Writer) {
	if len(args) < 3 {
		fmt.Fprintln(out, "usage: set <key> <value>")
		return
	}
	prev, err := c.Set(ctx, args[1], strings.Join(args[2:], " "))
	if err != nil {
		fmt.Fprintf(out, "error: %v\n", err)
		return
	}
	if prev != "" {
		fmt.Fprintf(out, "ok (prev=%q)\n", prev)
		return
	}
	fmt.Fprintln(out, "ok")
}

func cmdGet(ctx context.Context, c Cluster, args []string, out io.Writer) {
	if len(args) != 2 {
		fmt.Fprintln(out, "usage: get <key>")
		return
	}
	val, ok, err := c.Get(ctx, args[1])
	if err != nil {
		fmt.Fprintf(out, "error: %v\n", err)
		return
	}
	if !ok {
		fmt.Fprintln(out, "(nil)")
		return
	}
	fmt.Fprintln(out, val)
}

func cmdStatus(_ context.Context, c Cluster, _ []string, out io.Writer) {
	for _, line := range c.Status() {
		fmt.Fprintln(out, line)
	}
}

func cmdNodeOp(
	op func(context.Context, Cluster, uint64) error,
) func(context.Context, Cluster, []string, io.Writer) {
	return func(ctx context.Context, c Cluster, args []string, out io.Writer) {
		id, ok := parseID(args, out)
		if !ok {
			return
		}
		if err := op(ctx, c, id); err != nil {
			fmt.Fprintf(out, "error: %v\n", err)
			return
		}
		fmt.Fprintln(out, "ok")
	}
}

func cmdData(_ context.Context, c Cluster, args []string, out io.Writer) {
	var id uint64
	if len(args) == 2 {
		var ok bool
		if id, ok = parseID(args, out); !ok {
			return
		}
	}
	m, err := c.Data(id)
	if err != nil {
		fmt.Fprintf(out, "error: %v\n", err)
		return
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		fmt.Fprintf(out, "%s = %s\n", k, m[k])
	}
}

func cmdLog(ctx context.Context, c Cluster, args []string, out io.Writer) {
	id, ok := parseID(args, out)
	if !ok {
		return
	}
	lines, err := c.Log(ctx, id)
	if err != nil {
		fmt.Fprintf(out, "error: %v\n", err)
		return
	}
	for _, l := range lines {
		fmt.Fprintln(out, l)
	}
}

func cmdSeed(ctx context.Context, c Cluster, args []string, out io.Writer) {
	if len(args) != 2 {
		fmt.Fprintln(out, "usage: seed <n>")
		return
	}
	n, err := strconv.Atoi(args[1])
	if err != nil || n <= 0 {
		fmt.Fprintf(out, "invalid count %q\n", args[1])
		return
	}
	for i := 1; i <= n; i++ {
		if _, err := c.Set(ctx, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			fmt.Fprintf(out, "error at %d: %v\n", i, err)
			return
		}
	}
	fmt.Fprintf(out, "seeded %d keys\n", n)
}

func parseID(args []string, out io.Writer) (uint64, bool) {
	if len(args) != 2 {
		fmt.Fprintf(out, "usage: %s <id>\n", args[0])
		return 0, false
	}
	id, err := strconv.ParseUint(args[1], 10, 64)
	if err != nil {
		fmt.Fprintf(out, "invalid id %q\n", args[1])
		return 0, false
	}
	return id, true
}
