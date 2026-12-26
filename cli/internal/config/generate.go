package config

import (
	"os"

	"gopkg.in/yaml.v3"
)

const localCollectorConfigTemplate = `# loza.local.yaml — minimal LOZA collector configuration for local development only.
#
# WARNING: This file is for local development only. Do NOT use in production:
# - Binds to loopback (127.0.0.1:9308) with API-key authentication disabled.
# - Sets storage.allow_ephemeral_key: true so the collector starts without
#   LOZA_STORAGE_ENCRYPTION_KEY (ephemeral keys do not persist across restarts).
# - Disables LQL by default so no external lql binary is required.

version: "1.0"

collector:
  addr: "127.0.0.1:9308"
  server:
    http:
      addr: "127.0.0.1:9308"

auth:
  enabled: false

storage:
  primary: "duckdb"
  # Local development only: remove allow_ephemeral_key and set
  # LOZA_STORAGE_ENCRYPTION_KEY for persistent or production deployments.
  allow_ephemeral_key: true

duckdb:
  path: "loza.db"

lql:
  enabled: false
  optional: true
`

func Generate(path string, cfg Config) error {
	raw, err := yaml.Marshal(cfg)
	if err != nil {
		return err
	}
	return os.WriteFile(path, raw, 0o600)
}

func GenerateLocalCollectorConfig(path string) error {
	return os.WriteFile(path, []byte(localCollectorConfigTemplate), 0o600)
}
