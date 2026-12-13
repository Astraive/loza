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

func QueryCommand(ctx context.Context, cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("query", flag.ContinueOnError)
	_ = fs.String("engine", "duckdb", "deprecated: raw SQL engines are unsupported; collector queries use LQL")
	lqlQuery := fs.String("q", "", "LQL query")
	rawSQL := fs.Bool("raw-sql", false, "deprecated: raw SQL is unsupported; use LQL with -q")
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
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *rawSQL {
		return fmt.Errorf("--raw-sql is deprecated and unsupported: Collector queries use LQL to enforce collector and environment scope isolation; run an LQL query instead, e.g. `loza query -q \"FROM events\" --limit 10 --format json`")
	}
	if *lqlQuery == "" {
		return fmt.Errorf("-q flag is required")
	}

	result, err := client.QueryLQL(cfg.CollectorURL, *lqlQuery, parameters, *rowLimit)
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
