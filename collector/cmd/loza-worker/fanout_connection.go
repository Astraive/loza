package main

import (
	"os"
	"strings"

	collectorconfig "github.com/astraive/loza/collector/internal/config"
	"github.com/astraive/loza/collector/internal/fanout"
)

func fanoutOutputsFromFileWithConnections(outputs []collectorconfig.FanoutOutputConfig, connections []collectorconfig.DatabaseConnectionConfig) []fanout.Output {
	mapped := fanout.OutputsFromFile(outputs)
	byName := make(map[string]collectorconfig.DatabaseConnectionConfig, len(connections))
	for _, connection := range connections {
		byName[strings.TrimSpace(connection.Name)] = connection
	}
	for i := range mapped {
		name := mapped[i].Connection
		if name == "" {
			continue
		}
		connection, ok := byName[name]
		if !ok {
			continue
		}
		fanout.ApplyConnectionFields(&mapped[i], fanout.DatabaseConnection{
			Backend:   connection.Type,
			Path:      connection.Path,
			Host:      connection.Host,
			Port:      connection.Port,
			Hosts:     connection.Hosts,
			Database:  connection.Database,
			Username:  os.Getenv(strings.TrimSpace(connection.UsernameEnv)),
			Password:  os.Getenv(strings.TrimSpace(connection.PasswordEnv)),
			SSLMode:   connection.SSLMode,
			Table:     connection.Table,
			RawColumn: connection.RawColumn,
			StoreRaw:  connection.StoreRaw,
			Schema:    connection.Schema,
		})
	}
	return mapped
}
