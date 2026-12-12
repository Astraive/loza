package main

import (
	"testing"

	collectorconfig "github.com/astraive/loza/collector/internal/config"
	"github.com/astraive/loza/collector/internal/fanout"
)

func TestWorkerPostgresDSNTrimsEnvVarNames(t *testing.T) {
	t.Setenv("MASS0145_PG_USER", "alice")
	t.Setenv("MASS0145_PG_PASSWORD", "s3cr3t")

	outputs := fanoutOutputsFromFileWithConnections(
		[]collectorconfig.FanoutOutputConfig{{
			Name:       "pg-out",
			Type:       fanout.SinkPostgres,
			Connection: "pg-main",
			Enabled:    true,
		}},
		[]collectorconfig.DatabaseConnectionConfig{{
			Name:        "pg-main",
			Type:        fanout.SinkPostgres,
			Host:        "db.internal",
			Port:        5432,
			Database:    "events",
			UsernameEnv: "  MASS0145_PG_USER \t",
			PasswordEnv: "\nMASS0145_PG_PASSWORD  ",
			SSLMode:     "disable",
		}},
	)
	if len(outputs) != 1 {
		t.Fatalf("len(outputs) = %d, want 1", len(outputs))
	}

	got := outputs[0].PostgresDSN
	want := "postgres://alice:s3cr3t@db.internal:5432/events?sslmode=disable"
	if got != want {
		t.Fatalf("PostgresDSN = %q, want %q", got, want)
	}
}
