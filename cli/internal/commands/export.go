package commands

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"strings"
	"time"

	"github.com/astraive/loza/cli/internal/client"
	"github.com/astraive/loza/cli/internal/config"
)

func ExportCommand(cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("export", flag.ContinueOnError)
	_ = fs.String("engine", "", "deprecated: ignored (export uses LQL)")
	lqlQuery := fs.String("q", "", "LQL query (overrides --table)")
	outputPath := fs.String("o", "export.ndjson", "output file path")
	// --output is the documented spelling; keep -o as a backwards-compatible alias.
	fs.StringVar(outputPath, "output", "export.ndjson", "output file path")
	format := fs.String("format", "ndjson", "output format (ndjson, csv, json)")
	table := fs.String("table", "events", "table name to query when -q is not provided")
	since := fs.String("since", "", "filter events with timestamp >= value (RFC3339 or duration, e.g. 1h)")
	until := fs.String("until", "", "filter events with timestamp <= value (RFC3339 or duration)")
	limit := fs.Int("limit", 0, "rows per page (0 = collector default 1000, max 1000)")
	maxRows := fs.Int("max-rows", 0, "maximum total rows to export (0 = unlimited)")
	parameters := map[string]any{}
	fs.Func("param", "typed LQL parameter (key=value; repeatable)", func(raw string) error {
		key, value, err := parseQueryParameter(raw)
		if err != nil {
			return err
		}
		parameters[key] = value
		return nil
	})
	if err := fs.Parse(args); err != nil {
		return err
	}

	outFmt := strings.ToLower(strings.TrimSpace(*format))
	switch outFmt {
	case "ndjson", "csv", "json":
	case "parquet":
		return fmt.Errorf("parquet export is not supported; use --format ndjson or --format csv")
	default:
		return fmt.Errorf("unsupported export format: %s (expected ndjson, csv, or json)", *format)
	}
	if *limit < 0 {
		return fmt.Errorf("--limit must be non-negative")
	}
	if *maxRows < 0 {
		return fmt.Errorf("--max-rows must be non-negative")
	}
	query := strings.TrimSpace(*lqlQuery)
	if query == "" {
		safeTable := strings.TrimSpace(*table)
		if safeTable == "" {
			safeTable = "events"
		}
		if !isValidIdentifier(safeTable) {
			return fmt.Errorf("invalid table name: must start with letter/underscore, contain only alphanumeric/underscore")
		}
		query = fmt.Sprintf("from %s", safeTable)
	}

	query, boundParams, err := applyTimeWindowLQL(query, parameters, *since, *until, time.Now().UTC())
	if err != nil {
		return err
	}

	ctx := collectorScopeContext(context.Background(), cfg)

	pageSize := *limit
	if pageSize <= 0 || pageSize > 1000 {
		pageSize = 1000
	}

	var (
		columns []string
		allRows []any
		cursor  string
	)
	for {
		reqLimit := pageSize
		if *maxRows > 0 {
			remaining := *maxRows - len(allRows)
			if remaining <= 0 {
				break
			}
			if remaining < reqLimit {
				reqLimit = remaining
			}
		}

		raw, err := client.QueryLQLWithCursorContext(ctx, cfg.CollectorURL, query, boundParams, reqLimit, cursor)
		if err != nil {
			return err
		}

		var page client.LQLQueryResponse
		if err := json.Unmarshal(raw, &page); err != nil {
			return fmt.Errorf("decode lql query response: %w", err)
		}
		if len(columns) == 0 && len(page.Columns) > 0 {
			columns = page.Columns
		}
		allRows = append(allRows, page.Rows...)

		if *maxRows > 0 && len(allRows) >= *maxRows {
			allRows = allRows[:*maxRows]
			break
		}
		if !page.HasMore || strings.TrimSpace(page.NextCursor) == "" {
			break
		}
		if page.NextCursor == cursor {
			return fmt.Errorf("collector returned duplicate pagination cursor")
		}
		cursor = page.NextCursor
	}

	var encoded []byte
	switch outFmt {
	case "ndjson":
		encoded, err = formatRowsNDJSON(columns, allRows)
	case "csv":
		encoded, err = formatRowsCSV(columns, allRows)
	case "json":
		encoded, err = formatRowsJSON(columns, allRows)
	}
	if err != nil {
		return err
	}

	return writeFile(*outputPath, encoded)
}

func writeFile(path string, data []byte) error {
	return writeFileBytes(path, data)
}
