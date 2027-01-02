package main

import (
	"fmt"
	"strings"

	"github.com/astraive/loza/collector/internal/fanout"
)

func applyFanoutConnection(output *fanout.Output, cfg collectorConfig) error {
	name := strings.TrimSpace(output.Connection)
	for _, connection := range cfg.databaseConnections {
		if connection.name != name {
			continue
		}
		if !connection.enabled {
			continue
		}
		backend := connection.backend
		outputType := output.SinkType
		if outputType == "" {
			outputType = fanout.SinkDuckDB
		}
		if outputType == "postgresql" {
			outputType = fanout.SinkPostgres
		}
		if backend != outputType {
			return fmt.Errorf("fanout output %q connection %q backend %q does not match output type %q", output.Name, name, backend, outputType)
		}
		fanout.ApplyConnectionFields(output, fanout.DatabaseConnection{
			Backend:       backend,
			Path:          connection.path,
			Host:          connection.host,
			Port:          connection.port,
			Hosts:         connection.hosts,
			Database:      connection.database,
			Username:      connection.username,
			Password:      connection.password,
			SSLMode:       connection.sslMode,
			Table:         connection.table,
			RawColumn:     connection.rawColumn,
			StoreRaw:      connection.storeRaw,
			LegacyRawOnly: connection.legacyRawOnly,
			Schema:        connection.schema,
		})
		return nil
	}
	return fmt.Errorf("fanout output %q references unknown database connection %q", output.Name, name)
}
