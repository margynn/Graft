package pkg

import (
	secondaryAdapter "github.com/margynn/graft/legacy/pkg/infrastructure/adapter/secondary"
	secondaryPort "github.com/margynn/graft/legacy/pkg/infrastructure/port/secondary"
)

func Shutdown(peer string) error {
	client := secondaryPort.NewRpcClientPort(secondaryAdapter.NewClusterClient())
	return client.Shutdown(peer)
}
