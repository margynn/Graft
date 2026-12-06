package main

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"time"

	"github.com/margynn/graft"
	"github.com/margynn/graft/driver"
)

func startNode(
	nodeID graft.NodeID,
	peers []graft.NodeID,
	transport *transport,
) (*driver.D, error) {
	store, err := newStore(fmt.Sprintf("log_%d", nodeID))
	if err != nil {
		return nil, err
	}
	machine, err := newStateMachine(fmt.Sprintf("fsm_%d", nodeID))
	if err != nil {
		return nil, err
	}

	d, err := driver.New(
		nodeID,
		peers,
		store,
		transport,
		machine,
		driver.WithLogger(slog.Default()),
	)
	if err != nil {
		return nil, err
	}

	return d, nil
}

func main() {
	peers := []graft.NodeID{1, 2, 3}
	drivers := map[graft.NodeID]*driver.D{}
	transport, err := newTransport(peers)
	if err != nil {
		log.Fatal(err)
	}

	// Every address is known: start each node and serve it on its listener.
	for _, id := range peers {
		d, err := startNode(id, peers, transport)
		if err != nil {
			log.Fatal(err)
		}
		drivers[id] = d
		go func() {
			if err := transport.serve(id, d); err != nil {
				log.Fatal(err)
			}
		}()
	}

	time.Sleep(2 * time.Second)

	for _, d := range drivers {
		cmd := command{
			Op:    "put",
			Key:   "X",
			Value: []byte{12},
		}
		out, err := d.Execute(context.Background(), cmd.encode())
		log.Print(out, err)
	}

	for _, d := range drivers {
		cmd := command{
			Op:    "put",
			Key:   "X",
			Value: []byte{34},
		}
		out, err := d.Execute(context.Background(), cmd.encode())
		log.Print(out, err)
	}

	select {}
}
