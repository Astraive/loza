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
	}

	fs := flag.NewFlagSet("query", flag.ContinueOnError)
	lqlQuery := fs.String("q", "", "LQL query")
	dsnFlag := fs.String("dsn", "", "collector loza:// DSN")
	endpointFlag := fs.String("endpoint", "", "collector HTTP(S) endpoint URL")
	collectorFlag := fs.String("collector", "", "target collector slug")
	envFlag := fs.String("env", "", "target environment for X-Loza-Env")
	serviceFlag := fs.String("service", "", "optional service name for X-Loza-Service")
	databaseConnFlag := fs.String("database-connection", "", "optional Collector database connection name")
	format := fs.String("format", "", "output format: table, json, csv")
	rowLimit := fs.Int("limit", 0, "limit rows (0 = collector default)")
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

	result, err := client.QueryLQLWithConnection(ctx, conn, *lqlQuery, parameters, *rowLimit)
	if err != nil {
		return err
	}

	outFmt := *format
	if outFmt == "" {
		outFmt = output.GetFormat(ctx)
	}

	switch outFmt {
	case "json":
		fmt.Println(string(result))
		return nil
	case "csv":
		return printCSV(result)
	default:
		return printTable(result)
	}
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
