package fanout

import (
	"net"
	"net/url"
	"strconv"
	"strings"
)

// DatabaseConnection holds resolved database connection fields that can be
// mapped onto a fanout Output.
type DatabaseConnection struct {
	Backend       string
	Path          string
	Host          string
	Port          int
	Hosts         []string
	Database      string
	Username      string
	Password      string
	SSLMode       string
	Table         string
	RawColumn     string
	StoreRaw      bool
	LegacyRawOnly bool
	Schema        map[string]string
}

// NormalizeBackend lowercases and trims a backend identifier and normalizes
// the "postgresql" alias to SinkPostgres.
func NormalizeBackend(backend string) string {
	normalized := strings.ToLower(strings.TrimSpace(backend))
	if normalized == "postgresql" {
		return SinkPostgres
	}
	return normalized
}

// PostgresDSN formats a PostgreSQL connection URL, defaulting port 0 to 5432
// and empty sslMode to "require".
func PostgresDSN(host string, port int, database, username, password, sslMode string) string {
	if port == 0 {
		port = 5432
	}
	u := &url.URL{
		Scheme: "postgres",
		Host:   net.JoinHostPort(strings.TrimSpace(host), strconv.Itoa(port)),
		Path:   "/" + strings.TrimSpace(database),
		User:   url.UserPassword(username, password),
	}
	mode := strings.TrimSpace(sslMode)
	if mode == "" {
		mode = "require"
	}
	query := u.Query()
	query.Set("sslmode", mode)
	u.RawQuery = query.Encode()
	return u.String()
}

// ApplyConnectionFields maps backend-specific fields from conn onto output for
// DuckDB, Postgres, and ClickHouse connections.
func ApplyConnectionFields(output *Output, conn DatabaseConnection) {
	switch NormalizeBackend(conn.Backend) {
	case SinkDuckDB:
		storeRaw := conn.StoreRaw
		output.DuckDBPath = strings.TrimSpace(conn.Path)
		output.DuckDBTable = strings.TrimSpace(conn.Table)
		output.DuckDBRawColumn = strings.TrimSpace(conn.RawColumn)
		output.DuckDBStoreRaw = &storeRaw
	case SinkPostgres:
		output.PostgresDSN = PostgresDSN(conn.Host, conn.Port, conn.Database, conn.Username, conn.Password, conn.SSLMode)
		output.PostgresTable = strings.TrimSpace(conn.Table)
		output.PostgresRawColumn = strings.TrimSpace(conn.RawColumn)
		output.PostgresStoreRaw = conn.StoreRaw
		output.PostgresLegacyRawOnly = conn.LegacyRawOnly
		output.PostgresSchema = conn.Schema
	case SinkClickHouse:
		output.ClickHouseAddrs = append([]string(nil), conn.Hosts...)
		output.ClickHouseDatabase = strings.TrimSpace(conn.Database)
		output.ClickHouseUsername = conn.Username
		output.ClickHousePassword = conn.Password
		output.ClickHouseTable = strings.TrimSpace(conn.Table)
		output.ClickHouseRawCol = strings.TrimSpace(conn.RawColumn)
		output.ClickHouseStoreRaw = conn.StoreRaw
		output.ClickHouseLegacyRawOnly = conn.LegacyRawOnly
		output.ClickHouseSchema = conn.Schema
	}
}
