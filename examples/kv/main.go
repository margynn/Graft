package main

import (
	"log"
	"os"

	"github.com/margynn/graft"
)

func main() {
	c, err := newCluster("data", []graft.NodeID{1, 2, 3})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	newREPL(c, os.Stdout).Run(os.Stdin)
}
