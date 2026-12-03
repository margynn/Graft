package main

import (
	"fmt"
	"log"

	"github.com/margynn/graft"
	"github.com/margynn/graft/driver"
)

func startNode(nodeID graft.NodeID) (*driver.D, error) {
	store, err := newStore(fmt.Sprintf("log_%d", nodeID))
	if err != nil {
		return nil, err
	}
	transport, err := newTransport()
	if err != nil {
		return nil, err
	}
	stateMachine, err := newStateMachine(fmt.Sprintf("fsm_%d", nodeID))
	d, err := driver.New(
		nodeID,
		[]graft.NodeID{},
		store,
		transport,
		stateMachine,
	)
	if err != nil {
		return nil, err
	}
	return d, nil
}

func main() {
	d, err := startNode(graft.NodeID(1))
	if err != nil {
		log.Fatal(err)
	}
	<-d.Done()
}
