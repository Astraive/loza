package commands

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"strings"

	"github.com/astraive/loza/cli/internal/client"
	"github.com/astraive/loza/cli/internal/config"
)

func ExportCommand(cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("export", flag.ContinueOnError)
	_ = fs.String("engine", "duckdb", "deprecated: ignored by scoped collector export")
	outputPath := fs.String("o", "export.ndjson", "output file path")
	// --output is the documented spelling; keep -o as a backwards-compatible alias.
	fs.StringVar(outputPath, "output", "export.ndjson", "output file path")
	format := fs.String("format", "ndjson", "output format (ndjson)")
	table := fs.String("table", "events", "table name to query (only \"events\" is supported)")
	limit := fs.Int("limit", 0, "maximum events to export (0 = collector default)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	safeTable := strings.TrimSpace(*table)
	if safeTable == "" {
		safeTable = "events"
	}
	if !isValidIdentifier(safeTable) {
		return fmt.Errorf("invalid table name: must start with letter/underscore, contain only alphanumeric/underscore")
	}
	if safeTable != "events" {
		return fmt.Errorf("unsupported table %q: scoped collector export only supports \"events\"", safeTable)
	}

	result, err := client.QueryScoped(cfg.CollectorURL, client.ScopedQueryRequest{
		Limit: *limit,
	})
	if err != nil {
		return err
	}

	return writeExport(*outputPath, result, *format)
}

func writeExport(path string, data []byte, format string) error {
	switch format {
	case "ndjson":
		ndjson, err := formatRowsAsNDJSON(data)
		if err != nil {
			return err
		}
		return writeFile(path, ndjson)
	case "parquet":
		return fmt.Errorf("parquet export is not implemented; use --format ndjson")
	default:
		return fmt.Errorf("unsupported export format: %s", format)
	}
}

func formatRowsAsNDJSON(data []byte) ([]byte, error) {
	var payload struct {
		Columns []string `json:"columns"`
		Rows    []any    `json:"rows"`
	}
	if err := json.Unmarshal(data, &payload); err != nil {
		return nil, fmt.Errorf("decode export response: %w", err)
	}
	var buf bytes.Buffer
	for _, rawRow := range payload.Rows {
		var record any = rawRow
		if values, ok := rawRow.([]any); ok && len(payload.Columns) > 0 {
			mapped := make(map[string]any, len(payload.Columns))
			for i, col := range payload.Columns {
				if i < len(values) {
					mapped[col] = values[i]
				}
			}
			record = mapped
		}
		line, err := json.Marshal(record)
		if err != nil {
			return nil, fmt.Errorf("marshal export row: %w", err)
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	return buf.Bytes(), nil
}

func writeFile(path string, data []byte) error {
	return writeFileBytes(path, data)
}
