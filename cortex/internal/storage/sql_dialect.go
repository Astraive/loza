package storage

import (
	"strconv"
	"strings"
)

// sqlDialect encapsulates backend-specific SQL syntax differences between
// DuckDB and PostgreSQL so shared sub-store implementations can run against
// both databases from a single canonical query definition.
type sqlDialect struct {
	numberedPlaceholders     bool
	quoteUserColumn          bool
	eventBatchChunkSize      int
	graphBatchChunkSize      int
	updateNodeTypeOnConflict bool
}

var (
	duckdbDialect = sqlDialect{
		numberedPlaceholders:     false,
		quoteUserColumn:          false,
		eventBatchChunkSize:      duckDBEventBatchChunkSize,
		graphBatchChunkSize:      duckDBGraphBatchChunkSize,
		updateNodeTypeOnConflict: false,
	}
	postgresDialect = sqlDialect{
		numberedPlaceholders:     true,
		quoteUserColumn:          true,
		eventBatchChunkSize:      eventBatchChunkSize,
		graphBatchChunkSize:      graphBatchChunkSize,
		updateNodeTypeOnConflict: true,
	}
)

func (d sqlDialect) nodeUpsertClause() string {
	if d.updateNodeTypeOnConflict {
		return " ON CONFLICT (id) DO UPDATE SET type = EXCLUDED.type, label = EXCLUDED.label, attributes = EXCLUDED.attributes, updated_at = EXCLUDED.updated_at"
	}
	return " ON CONFLICT (id) DO UPDATE SET label = EXCLUDED.label, attributes = EXCLUDED.attributes, updated_at = EXCLUDED.updated_at"
}

const (
	duckdbEventCols   = `id, event_id, timestamp, service, environment, release, schema_version, event_version, event, kind, level, outcome, duration_ms, trace_id, span_id, trace_flags, request_id, http, user, tenant, attrs, error, checkpoints, processes, groups, timers, links, sdk_name, sdk_version, sdk_language, raw, provenance, incident_id, created_at`
	postgresEventCols = `id, event_id, timestamp, service, environment, release, schema_version, event_version, event, kind, level, outcome, duration_ms, trace_id, span_id, trace_flags, request_id, http, "user", tenant, attrs, error, checkpoints, processes, groups, timers, links, sdk_name, sdk_version, sdk_language, raw, provenance, incident_id, created_at`
)

// eventColumns returns the ordered 34-column projection for the events table,
// quoting the reserved "user" identifier when required by the dialect.
func (d sqlDialect) eventColumns() string {
	if d.quoteUserColumn {
		return postgresEventCols
	}
	return duckdbEventCols
}

// appendValuesPlaceholders appends rowCount parenthesized value tuples with
// colCount placeholders each to b using the dialect's native placeholder syntax
// ('?' for DuckDB, '$1', '$2', ... for PostgreSQL).
func (d sqlDialect) appendValuesPlaceholders(b *strings.Builder, rowCount, colCount int) {
	if rowCount <= 0 || colCount <= 0 {
		return
	}
	if !d.numberedPlaceholders {
		var tuple strings.Builder
		tuple.Grow(colCount*3 + 2)
		tuple.WriteByte('(')
		for c := 0; c < colCount; c++ {
			if c > 0 {
				tuple.WriteString(", ")
			}
			tuple.WriteByte('?')
		}
		tuple.WriteByte(')')
		rowTuple := tuple.String()
		for r := 0; r < rowCount; r++ {
			if r > 0 {
				b.WriteString(", ")
			}
			b.WriteString(rowTuple)
		}
		return
	}

	var numBuf [20]byte
	seq := 1
	for r := 0; r < rowCount; r++ {
		if r > 0 {
			b.WriteString(", ")
		}
		b.WriteByte('(')
		for c := 0; c < colCount; c++ {
			if c > 0 {
				b.WriteString(", ")
			}
			b.WriteByte('$')
			b.Write(strconv.AppendInt(numBuf[:0], int64(seq), 10))
			seq++
		}
		b.WriteByte(')')
	}
}

// rebind converts canonical '?' placeholders into the active backend's
// placeholder syntax ('?' for DuckDB, '$1', '$2', ... for Postgres) without
// mutating string literals, quoted identifiers, or SQL comments.
func (d sqlDialect) rebind(query string) string {
	if !d.numberedPlaceholders || !strings.ContainsRune(query, '?') {
		return query
	}
	rebound, _ := d.bind(query)
	return rebound
}

// copyQuoted copies a SQL single- or double-quoted token (handling doubled
// quote escapes) starting at index i into b and returns the next index.
func copyQuoted(b *strings.Builder, s string, i int, quote byte) int {
	b.WriteByte(quote)
	for i++; i < len(s); i++ {
		b.WriteByte(s[i])
		if s[i] == quote {
			if i+1 < len(s) && s[i+1] == quote {
				b.WriteByte(s[i+1])
				i++
				continue
			}
			return i + 1
		}
	}
	return i
}

// bind rewrites both sequential '?' placeholders and indexed '?1', '?2', ...
// placeholders (used when a query references the same argument multiple times)
// for the active dialect, returning the rebound SQL and argument slice.
func (d sqlDialect) bind(query string, args ...any) (string, []any) {
	if !strings.ContainsRune(query, '?') {
		return query, args
	}

	var b strings.Builder
	b.Grow(len(query) + 16)
	var expandedArgs []any
	hasIndexed := false
	seq := 0

	for i := 0; i < len(query); {
		ch := query[i]
		switch {
		case ch == '\'' || ch == '"':
			i = copyQuoted(&b, query, i, ch)
		case ch == '-' && i+1 < len(query) && query[i+1] == '-':
			end := strings.IndexByte(query[i:], '\n')
			if end < 0 {
				b.WriteString(query[i:])
				i = len(query)
			} else {
				b.WriteString(query[i : i+end+1])
				i += end + 1
			}
		case ch == '/' && i+1 < len(query) && query[i+1] == '*':
			end := strings.Index(query[i+2:], "*/")
			if end < 0 {
				b.WriteString(query[i:])
				i = len(query)
			} else {
				b.WriteString(query[i : i+end+4])
				i += end + 4
			}
		case ch == '?':
			j := i + 1
			for j < len(query) && query[j] >= '0' && query[j] <= '9' {
				j++
			}
			if j > i+1 {
				if idx, err := strconv.Atoi(query[i+1 : j]); err == nil && idx >= 1 {
					if d.numberedPlaceholders {
						b.WriteByte('$')
						b.WriteString(query[i+1 : j])
					} else {
						if !hasIndexed {
							hasIndexed = true
							expandedArgs = make([]any, 0, len(args)+2)
						}
						b.WriteByte('?')
						if idx <= len(args) {
							expandedArgs = append(expandedArgs, args[idx-1])
						}
					}
					i = j
					continue
				}
			}
			seq++
			if d.numberedPlaceholders {
				b.WriteByte('$')
				b.WriteString(strconv.Itoa(seq))
			} else {
				b.WriteByte('?')
				if hasIndexed && seq <= len(args) {
					expandedArgs = append(expandedArgs, args[seq-1])
				}
			}
			i++
		default:
			b.WriteByte(ch)
			i++
		}
	}

	if hasIndexed && !d.numberedPlaceholders {
		return b.String(), expandedArgs
	}
	return b.String(), args
}
