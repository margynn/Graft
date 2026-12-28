package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/margynn/graft/example/repl"
)

func main() {
	dirFlag := flag.String("dir", "", "data directory (default: temporary directory)")
	flag.Parse()

	if err := run(*dirFlag); err != nil {
		log.Fatal(err)
	}
}

func run(dir string) error {
	if dir == "" {
		var err error
		dir, err = os.MkdirTemp("", "graft-example-*")
		if err != nil {
			return fmt.Errorf("mkdirtemp: %w", err)
		}
		defer os.RemoveAll(dir)
	}

	c := newCluster(dir)
	defer c.stopAll()

	bootCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := c.startNode(1, true); err != nil {
		return err
	}
	leader, err := c.waitLeader(bootCtx)
	if err != nil {
		return err
	}
	fmt.Printf("cluster ready (leader: node %d, dir: %s)\n", leader, dir)

	repl.Run(context.Background(), c, os.Stdin, os.Stdout)
	return nil
}
