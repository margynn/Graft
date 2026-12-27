package main

import (
	"log"
	"os"
)

func main() {
	c, err := newCluster("data")
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	newREPL(c, os.Stdout).Run(os.Stdin)
}
