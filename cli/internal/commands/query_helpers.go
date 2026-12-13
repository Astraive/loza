package commands

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// parseTimeFilter parses an RFC3339/RFC3339Nano timestamp or a positive relative
// duration (e.g. "30m", "1h", "7d") relative to now.
func parseTimeFilter(raw string, now time.Time) (time.Time, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return time.Time{}, fmt.Errorf("time filter is empty")
	}
	if ts, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
		return ts.UTC(), nil
	}
	if ts, err := time.Parse(time.RFC3339, trimmed); err == nil {
		return ts.UTC(), nil
	}
	if strings.HasSuffix(trimmed, "d") && len(trimmed) > 1 {
		daysStr := strings.TrimSuffix(trimmed, "d")
		if days, err := strconv.ParseFloat(daysStr, 64); err == nil && days > 0 {
			dur := time.Duration(days * float64(24*time.Hour))
			return now.UTC().Add(-dur), nil
		}
	}
	if dur, err := time.ParseDuration(trimmed); err == nil {
		if dur <= 0 {
			return time.Time{}, fmt.Errorf("duration %q must be positive", raw)
		}
		return now.UTC().Add(-dur), nil
	}
	return time.Time{}, fmt.Errorf("invalid time value %q: expected RFC3339 timestamp or relative duration (e.g. 30m, 1h, 7d)", raw)
}

func uniqueParamName(base string, params map[string]any) string {
	if _, exists := params[base]; !exists {
		return base
	}
	for i := 1; ; i++ {
		candidate := fmt.Sprintf("%s_%d", base, i)
		if _, exists := params[candidate]; !exists {
			return candidate
		}
	}
}

// findFirstUnquotedPipe returns the byte index of the first '|' outside of
// single- or double-quoted strings, or -1 if none exists.
func findFirstUnquotedPipe(query string) int {
	var quote byte
	escaped := false
	for i := 0; i < len(query); i++ {
		ch := query[i]
		if escaped {
			escaped = false
			continue
		}
		if quote != 0 {
			if ch == '\\' {
				escaped = true
			} else if ch == quote {
				quote = 0
			}
			continue
		}
		switch ch {
		case '\'', '"':
			quote = ch
		case '|':
			return i
		}
	}
	return -1
}

// applyTimeWindowLQL injects --since and --until predicates into an LQL pipeline
// immediately after the initial `from <source>` stage using bound timestamp
// parameters rather than string interpolation.
func applyTimeWindowLQL(query string, parameters map[string]any, sinceRaw, untilRaw string, now time.Time) (string, map[string]any, error) {
	sinceTrim := strings.TrimSpace(sinceRaw)
	untilTrim := strings.TrimSpace(untilRaw)

	cloned := make(map[string]any, len(parameters)+2)
	for k, v := range parameters {
		cloned[k] = v
	}
	if sinceTrim == "" && untilTrim == "" {
		return strings.TrimSpace(query), cloned, nil
	}

	var (
		sinceTime time.Time
		untilTime time.Time
		hasSince  bool
		hasUntil  bool
		err       error
	)
	if sinceTrim != "" {
		sinceTime, err = parseTimeFilter(sinceTrim, now)
		if err != nil {
			return "", nil, fmt.Errorf("invalid --since: %w", err)
		}
		hasSince = true
	}
	if untilTrim != "" {
		untilTime, err = parseTimeFilter(untilTrim, now)
		if err != nil {
			return "", nil, fmt.Errorf("invalid --until: %w", err)
		}
		hasUntil = true
	}
	if hasSince && hasUntil && sinceTime.After(untilTime) {
		return "", nil, fmt.Errorf("--since (%s) must not be after --until (%s)", sinceTime.Format(time.RFC3339), untilTime.Format(time.RFC3339))
	}

	var stages []string
	if hasSince {
		name := uniqueParamName("loza_since", cloned)
		cloned[name] = map[string]any{
			"type":  "timestamp",
			"value": sinceTime.UTC().Format(time.RFC3339Nano),
		}
		stages = append(stages, fmt.Sprintf("where timestamp >= $%s", name))
	}
	if hasUntil {
		name := uniqueParamName("loza_until", cloned)
		cloned[name] = map[string]any{
			"type":  "timestamp",
			"value": untilTime.UTC().Format(time.RFC3339Nano),
		}
		stages = append(stages, fmt.Sprintf("where timestamp <= $%s", name))
	}

	injected := strings.Join(stages, " | ")
	trimmedQuery := strings.TrimSpace(query)
	if pipeIdx := findFirstUnquotedPipe(trimmedQuery); pipeIdx >= 0 {
		head := strings.TrimSpace(trimmedQuery[:pipeIdx])
		tail := strings.TrimSpace(trimmedQuery[pipeIdx:])
		return fmt.Sprintf("%s | %s %s", head, injected, tail), cloned, nil
	}
	return fmt.Sprintf("%s | %s", trimmedQuery, injected), cloned, nil
}

func rowToObject(r any, columns []string) map[string]any {
	if m, ok := r.(map[string]any); ok {
		return m
	}
	if vals, ok := r.([]any); ok {
		obj := make(map[string]any, len(columns))
		for i, col := range columns {
			if i < len(vals) {
				obj[col] = vals[i]
			} else {
				obj[col] = nil
			}
		}
		return obj
	}
	return map[string]any{"value": r}
}

func extractRowStrings(r any, columns []string) []string {
	cols := make([]any, len(columns))
	for i, c := range columns {
		cols[i] = c
	}
	return extractRow(r, cols)
}

func formatRowsNDJSON(columns []string, rows []any) ([]byte, error) {
	var buf bytes.Buffer
	for _, r := range rows {
		line, err := json.Marshal(rowToObject(r, columns))
		if err != nil {
			return nil, fmt.Errorf("marshal ndjson row: %w", err)
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	return buf.Bytes(), nil
}

func formatRowsCSV(columns []string, rows []any) ([]byte, error) {
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	if len(columns) > 0 {
		if err := w.Write(columns); err != nil {
			return nil, err
		}
	}
	for _, r := range rows {
		if err := w.Write(extractRowStrings(r, columns)); err != nil {
			return nil, err
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func formatRowsJSON(columns []string, rows []any) ([]byte, error) {
	objects := make([]map[string]any, 0, len(rows))
	for _, r := range rows {
		objects = append(objects, rowToObject(r, columns))
	}
	raw, err := json.MarshalIndent(objects, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal json rows: %w", err)
	}
	return append(raw, '\n'), nil
}

func formatTableText(columns []string, rows []any) []byte {
	tableRows := make([][]string, 0, len(rows))
	for _, r := range rows {
		tableRows = append(tableRows, extractRowStrings(r, columns))
	}
	n := len(columns)
	for _, row := range tableRows {
		if len(row) > n {
			n = len(row)
		}
	}
	widths := make([]int, n)
	for i, h := range columns {
		widths[i] = len(h)
	}
	for _, row := range tableRows {
		for i, cell := range row {
			if len(cell) > widths[i] {
				widths[i] = len(cell)
			}
		}
	}
	var buf bytes.Buffer
	for i, h := range columns {
		if i > 0 {
			buf.WriteString("  ")
		}
		fmt.Fprintf(&buf, "%-*s", widths[i], h)
	}
	buf.WriteByte('\n')
	for i := range columns {
		if i > 0 {
			buf.WriteString("  ")
		}
		buf.WriteString(strings.Repeat("-", widths[i]))
	}
	buf.WriteByte('\n')
	for _, row := range tableRows {
		for i, cell := range row {
			if i > 0 {
				buf.WriteString("  ")
			}
			fmt.Fprintf(&buf, "%-*s", widths[i], cell)
		}
		buf.WriteByte('\n')
	}
	return buf.Bytes()
}
