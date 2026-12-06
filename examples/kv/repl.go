package main

import (
	"bufio"
	"context"
	"io"
)

/*
 High level : ce que voit un utilisateur du cluster
 - Le cluster est vu comme un tout. Les commandes suivent le leader automatiquement.
 - kv put <k> <v>
 - kv get <k>
 - kv del <k>
 - cluster status : vue agrégée (leader, term, santé)
 - cluster transfer <id>
 - cluster add <id> / cluster remove <id>
 - Ces commandes correspondent à l'API d'admin. C'est la partie qui pourra plus tard fonctionner à distance.

 Low level : un nœud précis ou l'infrastructure
 - Ici on vise un nœud explicitement, et on contourne la redirection.
 - node <id> status : rôle, term, commit, applied
 - node <id> kill / node <id> restart
 - node <id> dump : l'état de la state machine
 - node <id> log [n] : les entrées du log

 Transverse
 - watch : les événements de rôle et de leader
 - help [cmd] : affiche par défaut le high level seulement. help --all montre aussi le low level.
 - quit
*/

type replCmd struct { // name clash with kv command: call it replCmd
	usage string
	args  int // exact arg count, -1 = variable
	run   func(ctx context.Context, args []string) (string, error)
}

type repl struct {
	c    *cluster
	cmds map[string]replCmd // key: "kv put", "node kill", ...
	in   *bufio.Scanner
	out  io.Writer
}

func newREPL(c *cluster, in io.Reader, out io.Writer) *repl
func (r *repl) Run(ctx context.Context) error {
	return nil
}

// func (r *REPL) Run(ctx context.Context) error {
// 	for {
// 		fmt.Fprint(r.writer, "> ")

// 		line, err := r.reader.ReadString('\n')
// 		if err != nil {
// 			if errors.Is(err, io.EOF) {
// 				return nil
// 			}
// 			return err
// 		}

// 		line = strings.TrimSpace(line)
// 		if line == "" {
// 			continue
// 		}

// 		cmd, err := r.parser.Parse(line)
// 		if err != nil {
// 			fmt.Fprintln(r.writer, "parse error:", err)
// 			continue
// 		}

// 		if err := r.handler.Handle(ctx, cmd); err != nil {
// 			fmt.Fprintln(r.writer, "error:", err)
// 		}
// 	}
// }
