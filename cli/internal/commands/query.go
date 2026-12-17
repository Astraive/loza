package commands

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"math/big"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/astraive/loza/cli/internal/client"
	"github.com/astraive/loza/cli/internal/config"
	"github.com/astraive/loza/cli/internal/output"
)

func parseQueryParameter(raw string) (string, any, error) {
	key, value, ok := strings.Cut(raw, "=")
	if !ok || strings.TrimSpace(key) == "" {
		return "", nil, fmt.Errorf("query parameter must be key=value")
	}
	key = strings.TrimSpace(key)
	value = strings.TrimSpace(value)
	if value == "null" {
		return key, nil, nil
	}
	if value == "true" || value == "false" {
		return key, value == "true", nil
	}
	if integer, err := strconv.ParseInt(value, 10, 64); err == nil {
		return key, integer, nil
	}
	// An integer outside the int64 range must not fall through to ParseFloat:
	// float64 cannot represent every integer exactly and would round the value.
	// json.Number keeps the exact digits when the parameter is marshaled for the
	// collector (see encodeLQLParameters for the matching type tag).
	if integer, ok := new(big.Int).SetString(value, 10); ok {
		return key, json.Number(integer.String()), nil
	}
	if decimal, err := strconv.ParseFloat(value, 64); err == nil {
		return key, decimal, nil
	}
	return key, value, nil
}

func parseQueryStringParameter(raw string) (string, string, error) {
	key, value, ok := strings.Cut(raw, "=")
	if !ok || strings.TrimSpace(key) == "" {
		return "", "", fmt.Errorf("query parameter must be key=value")
	}
	return strings.TrimSpace(key), value, nil
}

func QueryCommand(ctx context.Context, cfg config.Config, args []string) error {
	for _, arg := range args {
		if arg == "--api-key" || strings.HasPrefix(arg, "--api-key=") {
			return fmt.Errorf("plain --api-key is not supported; use LOZA_API_KEY instead")
		}
		if arg == "--password" || strings.HasPrefix(arg, "--password=") {
			return fmt.Errorf("plain --password is not supported; use a DSN or environment variable instead")
		}
		if arg == "--raw-sql" || strings.HasPrefix(arg, "--raw-sql=") {
			return fmt.Errorf("--raw-sql is deprecated and no longer supported by scoped collectors; rewrite your query in LQL (for example: loza query -q \"FROM events | where level = 'error'\")")
		}
		if arg == "--engine" || strings.HasPrefix(arg, "--engine=") {
			return fmt.Errorf("--engine is deprecated and no longer supported; use LQL queries against the collector")
		}
	}

	fs := flag.NewFlagSet("query", flag.ContinueOnError)
	lqlQuery := fs.String("q", "", "LQL query")
	dsnFlag := fs.String("dsn", "", "collector loza:// DSN")
	endpointFlag := fs.String("endpoint", "", "collector HTTP(S) endpoint URL")
	collectorFlag := fs.String("collector", "", "target collector slug")
	envFlag := fs.String("env", "", "target environment for X-Loza-Env")
	serviceFlag := fs.String("service", "", "optional service name for X-Loza-Service")
	databaseConnFlag := fs.String("database-connection", "", "optional Collector database connection name")
	format := fs.String("format", "", "output format: table, json, csv, ndjson")
	rowLimit := fs.Int("limit", 0, "limit rows per page (0 = collector default)")
	since := fs.String("since", "", "filter events with timestamp >= value (RFC3339 or duration, e.g. 30m, 1h)")
	until := fs.String("until", "", "filter events with timestamp <= value (RFC3339 or duration)")
	cursorFlag := fs.String("cursor", "", "pagination cursor token from a previous query")
	fetchAll := fs.Bool("all", false, "follow next_cursor to fetch all matching pages")
	outputPath := fs.String("o", "", "optional output file path")
	fs.StringVar(outputPath, "output", "", "optional output file path")
	parameters := map[string]any{}
	fs.Func("param", "typed LQL parameter (key=value; repeatable)", func(raw string) error {
		key, value, err := parseQueryParameter(raw)
		if err != nil {
			return err
		}
		parameters[key] = value
		return nil
	})
	fs.Func("param-string", "string LQL parameter (key=value; repeatable)", func(raw string) error {
		key, value, err := parseQueryStringParameter(raw)
		if err != nil {
			return err
		}
		parameters[key] = value
		return nil
	})
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*lqlQuery) == "" {
		return fmt.Errorf("-q flag is required")
	}
	if *rowLimit < 0 {
		return fmt.Errorf("--limit must be non-negative")
	}

	query, boundParams, err := applyTimeWindowLQL(*lqlQuery, parameters, *since, *until, time.Now().UTC())
	if err != nil {
		return err
	}

	effectiveDSN := strings.TrimSpace(*dsnFlag)
	if effectiveDSN == "" {
		effectiveDSN = strings.TrimSpace(os.Getenv("LOZA_DSN"))
	}
	if effectiveDSN == "" {
		effectiveDSN = strings.TrimSpace(cfg.DSN)
	}

	conn, err := client.ResolveConnection(client.ConnectionConfig{
		DSN:                effectiveDSN,
		Endpoint:           *endpointFlag,
		Collector:          *collectorFlag,
		Env:                *envFlag,
		Service:            *serviceFlag,
		DatabaseConnection: *databaseConnFlag,
		DefaultEndpoint:    cfg.CollectorURL,
		DefaultCollector:   cfg.Collector,
		DefaultEnv:         cfg.Env,
		DefaultService:     cfg.Service,
	})
	if err != nil {
		return err
	}

	if strings.TrimSpace(*dsnFlag) != "" || strings.TrimSpace(*endpointFlag) != "" {
		client.AddAllowedOrigin(conn.Endpoint)
	}

	outFmt := strings.ToLower(strings.TrimSpace(*format))
	if outFmt == "" {
		outFmt = output.GetFormat(ctx)
	}

	var (
		rawResult []byte
		columns   []string
		rows      []any
		truncated bool
		nextCur   string
	)

	if *fetchAll {
		cursor := strings.TrimSpace(*cursorFlag)
		var lastPage client.LQLQueryResponse
		for {
			pageRaw, err := client.QueryLQLWithConnectionAndCursor(ctx, conn, query, boundParams, *rowLimit, cursor)
			if err != nil {
				return err
			}
			var page client.LQLQueryResponse
			if err := json.Unmarshal(pageRaw, &page); err != nil {
				return fmt.Errorf("decode lql query response: %w", err)
			}
			if len(columns) == 0 && len(page.Columns) > 0 {
				columns = page.Columns
			}
			rows = append(rows, page.Rows...)
			lastPage = page
			if !page.HasMore || strings.TrimSpace(page.NextCursor) == "" {
				break
			}
			if page.NextCursor == cursor {
				return fmt.Errorf("collector returned duplicate pagination cursor")
			}
			cursor = page.NextCursor
		}
		combined := client.LQLQueryResponse{
			Connection: lastPage.Connection,
			Backend:    lastPage.Backend,
			Columns:    columns,
			Rows:       rows,
			RowCount:   len(rows),
			Truncated:  false,
			HasMore:    false,
		}
		rawResult, err = json.Marshal(combined)
		if err != nil {
			return fmt.Errorf("marshal combined query response: %w", err)
		}
	} else {
		rawResult, err = client.QueryLQLWithConnectionAndCursor(ctx, conn, query, boundParams, *rowLimit, *cursorFlag)
		if err != nil {
			return err
		}
		var page client.LQLQueryResponse
		if err := json.Unmarshal(rawResult, &page); err == nil {
			columns = page.Columns
			rows = page.Rows
			truncated = page.Truncated
			nextCur = page.NextCursor
		}
	}

	if truncated {
		if nextCur != "" {
			fmt.Fprintf(os.Stderr, "warning: results truncated at %d rows; pass --cursor %s for the next page or --all to fetch all rows\n", len(rows), nextCur)
		} else {
			fmt.Fprintf(os.Stderr, "warning: results truncated at %d rows; pass --all to fetch all rows\n", len(rows))
		}
	}

	if outFile := strings.TrimSpace(*outputPath); outFile != "" {
		var content []byte
		switch outFmt {
		case "json":
			content = append(bytesTrimRightNewline(rawResult), '\n')
		case "ndjson":
			content, err = formatRowsNDJSON(columns, rows)
		case "csv":
			content, err = formatRowsCSV(columns, rows)
		default:
			content = formatTableText(columns, rows)
		}
		if err != nil {
			return err
		}
		return writeFileBytes(outFile, content)
	}

	switch outFmt {
	case "json":
		fmt.Println(string(rawResult))
		return nil
	case "ndjson":
		encoded, err := formatRowsNDJSON(columns, rows)
		if err != nil {
			return err
		}
		_, err = os.Stdout.Write(encoded)
		return err
	case "csv":
		return printCSV(rawResult)
	default:
		return printTable(rawResult)
	}
}

func bytesTrimRightNewline(b []byte) []byte {
	return []byte(strings.TrimRight(string(b), "\r\n"))
}

func printCSV(result []byte) error {
	var data map[string]any
	if err := json.Unmarshal(result, &data); err != nil {
		fmt.Println(string(result))
		return nil
	}
	cols, _ := data["columns"].([]any)
	rows, _ := data["rows"].([]any)
	headers := []string{}
	for _, c := range cols {
		headers = append(headers, fmt.Sprintf("%v", c))
	}
	w := csv.NewWriter(os.Stdout)
	if err := w.Write(headers); err != nil {
		return err
	}
	for _, r := range rows {
		cells := extractRow(r, cols)
		if err := w.Write(cells); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}

func printTable(result []byte) error {
	var data map[string]any
	if err := json.Unmarshal(result, &data); err != nil {
		fmt.Println(string(result))
		return nil
	}
	cols, _ := data["columns"].([]any)
	rows, _ := data["rows"].([]any)
	headers := []string{}
	for _, c := range cols {
		headers = append(headers, fmt.Sprintf("%v", c))
	}
	tableRows := [][]string{}
	for _, r := range rows {
		tableRows = append(tableRows, extractRow(r, cols))
	}
	output.PrintTable(headers, tableRows)
	return nil
}

func extractRow(r any, cols []any) []string {
	if row, ok := r.([]any); ok {
		cells := []string{}
		for _, c := range row {
			cells = append(cells, formatCell(c))
		}
		return cells
	}
	if row, ok := r.(map[string]any); ok {
		cells := []string{}
		for _, c := range cols {
			key := fmt.Sprintf("%v", c)
			cells = append(cells, formatCell(row[key]))
		}
		return cells
	}
	return []string{formatCell(r)}
}

func formatCell(v any) string {
	if v == nil {
		return "NULL"
	}
	switch val := v.(type) {
	case map[string]any, []any:
		b, err := json.Marshal(val)
		if err == nil {
			return string(b)
		}
	}
	return fmt.Sprintf("%v", v)
}
