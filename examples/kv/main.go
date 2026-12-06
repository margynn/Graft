package main

import (
	"context"
	"log"
	"time"

	"github.com/margynn/graft"
)

func main() {
	c, err := newCluster("data", []graft.NodeID{1, 2, 3, 4, 5})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := c.Close(); err != nil {
			log.Print(err)
		}
	}()

	// Placeholder until the REPL lands.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := command{Op: "put", Key: "X", Value: []byte{12}}
	out, err := c.Execute(ctx, cmd.encode())
	log.Printf("out=%v err=%v leader=%v", out, err, c.Leader())
}
