package main

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	publichttp "github.com/astraive/loza/collector/server/http"
)

const (
	defaultDLQListLimit = 100
	maxDLQListLimit     = 1000
	maxDLQBodyBytes     = 1 << 20
)

type parsedDLQRecord struct {
	RawLine        string
	Data           map[string]any
	DLQID          string
	HasPersistedID bool
	PositionalID   string
	EventID        string
	Service        string
	Collector      string
	Environment    string
	Error          string
	RawEvent       string
	Timestamp      time.Time
	HasTimestamp   bool
}

func parseDLQLine(line string, idx int) parsedDLQRecord {
	rec := parsedDLQRecord{
		RawLine:      line,
		PositionalID: fmt.Sprintf("dlq_%d", idx),
	}

	var record map[string]any
	if err := json.Unmarshal([]byte(line), &record); err != nil {
		record = map[string]any{
			"raw_event": line,
			"error":     "dlq_record_invalid_json",
		}
	}

	if id, ok := record["dlq_id"].(string); ok && strings.TrimSpace(id) != "" {
		rec.DLQID = strings.TrimSpace(id)
		rec.HasPersistedID = true
	} else {
		rec.DLQID = rec.PositionalID
		record["dlq_id"] = rec.DLQID
	}

	if raw, ok := record["raw"].(string); ok {
		rec.RawEvent = raw
		if _, hasRawEvent := record["raw_event"]; !hasRawEvent {
			record["raw_event"] = raw
		}
	} else if rawEvent, ok := record["raw_event"].(string); ok {
		rec.RawEvent = rawEvent
	}

	rec.Error = stringField(record, "error")
	rec.Collector = stringField(record, collectorOwnershipColumn)
	rec.Environment = stringField(record, environmentOwnershipColumn)
	rec.EventID = stringField(record, "event_id")
	rec.Service = stringField(record, "service")
	if tsStr := stringField(record, "timestamp"); tsStr != "" {
		if ts, err := parseDLQTimestamp(tsStr); err == nil {
			rec.Timestamp = ts
			rec.HasTimestamp = true
		}
	}

	// Backward-compatible fallback: promote ownership and identity fields from
	// embedded raw JSON for legacy DLQ records that lacked top-level fields.
	if rec.RawEvent != "" && (rec.Collector == "" || rec.Environment == "" || rec.EventID == "" || rec.Service == "" || !rec.HasTimestamp) {
		var rawMap map[string]any
		if json.Unmarshal([]byte(rec.RawEvent), &rawMap) == nil {
			if rec.Collector == "" {
				if v := stringField(rawMap, collectorOwnershipColumn); v != "" {
					rec.Collector = v
					record[collectorOwnershipColumn] = v
				}
			}
			if rec.Environment == "" {
				if v := stringField(rawMap, environmentOwnershipColumn); v != "" {
					rec.Environment = v
					record[environmentOwnershipColumn] = v
				}
			}
			if rec.EventID == "" {
				if v := stringField(rawMap, "event_id"); v != "" {
					rec.EventID = v
					record["event_id"] = v
				}
			}
			if rec.Service == "" {
				if v := stringField(rawMap, "service"); v != "" {
					rec.Service = v
					record["service"] = v
				}
			}
			if !rec.HasTimestamp {
				if tsStr := stringField(rawMap, "timestamp"); tsStr != "" {
					if ts, err := parseDLQTimestamp(tsStr); err == nil {
						rec.Timestamp = ts
						rec.HasTimestamp = true
					}
				}
			}
		}
	}

	rec.Data = record
	return rec
}

func stringField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	s, ok := v.(string)
	if !ok {
		return ""
	}
	return strings.TrimSpace(s)
}

func (r parsedDLQRecord) matchesScope(scope *publichttp.AuthorizedCollector) bool {
	if scope == nil {
		return true
	}
	if r.Collector == "" || r.Collector != scope.Name {
		return false
	}
	return r.Environment == scope.Environment
}

func (r parsedDLQRecord) matchesID(id string) bool {
	if id == "" {
		return false
	}
	if r.DLQID == id {
		return true
	}
	if r.EventID != "" && r.EventID == id {
		return true
	}
	return r.PositionalID == id
}

type dlqFilter struct {
	Service string
	Error   string
	EventID string
	Since   *time.Time
	Until   *time.Time
	Limit   int
	Offset  int
	DryRun  bool
	Keep    bool
}

func (f dlqFilter) matches(rec parsedDLQRecord) bool {
	if f.Service != "" && rec.Service != f.Service {
		return false
	}
	if f.EventID != "" && rec.EventID != f.EventID {
		return false
	}
	if f.Error != "" && !strings.Contains(strings.ToLower(rec.Error), strings.ToLower(f.Error)) {
		return false
	}
	if f.Since != nil {
		if !rec.HasTimestamp || rec.Timestamp.Before(*f.Since) {
			return false
		}
	}
	if f.Until != nil {
		if !rec.HasTimestamp || rec.Timestamp.After(*f.Until) {
			return false
		}
	}
	return true
}

type dlqCursorPayload struct {
	Offset int `json:"offset"`
}

func encodeDLQCursor(offset int) string {
	b, _ := json.Marshal(dlqCursorPayload{Offset: offset})
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeDLQCursor(cursor string) (int, error) {
	cursor = strings.TrimSpace(cursor)
	if cursor == "" {
		return 0, nil
	}
	if n, err := strconv.Atoi(cursor); err == nil {
		if n < 0 {
			return 0, fmt.Errorf("cursor offset must be non-negative")
		}
		return n, nil
	}
	decoded, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return 0, fmt.Errorf("invalid cursor")
	}
	var payload dlqCursorPayload
	if err := json.Unmarshal(decoded, &payload); err != nil || payload.Offset < 0 {
		return 0, fmt.Errorf("invalid cursor")
	}
	return payload.Offset, nil
}

func parseDLQTimestamp(raw string) (time.Time, error) {
	raw = strings.TrimSpace(raw)
	if ts, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return ts, nil
	}
	return time.Parse(time.RFC3339, raw)
}

type dlqRequestBody struct {
	Service string `json:"service"`
	Error   string `json:"error"`
	EventID string `json:"event_id"`
	Since   string `json:"since"`
	Until   string `json:"until"`
	Limit   *int   `json:"limit"`
	Offset  *int   `json:"offset"`
	Cursor  string `json:"cursor"`
	DryRun  *bool  `json:"dry_run"`
	Keep    *bool  `json:"keep"`
}

func parseDLQFilterFromRequest(r *http.Request, allowBody bool, defaultLimit, maxLimit int) (dlqFilter, error) {
	var f dlqFilter
	var sinceStr, untilStr, cursorStr string

	if allowBody && r.Body != nil {
		rawBody, err := io.ReadAll(io.LimitReader(r.Body, maxDLQBodyBytes))
		if err != nil {
			return f, fmt.Errorf("read request body: %w", err)
		}
		trimmed := bytes.TrimSpace(rawBody)
		if len(trimmed) > 0 {
			var body dlqRequestBody
			if err := json.Unmarshal(trimmed, &body); err != nil {
				return f, fmt.Errorf("invalid request body: %w", err)
			}
			f.Service = strings.TrimSpace(body.Service)
			f.Error = strings.TrimSpace(body.Error)
			f.EventID = strings.TrimSpace(body.EventID)
			sinceStr = strings.TrimSpace(body.Since)
			untilStr = strings.TrimSpace(body.Until)
			cursorStr = strings.TrimSpace(body.Cursor)
			if body.Limit != nil {
				if *body.Limit < 0 {
					return f, fmt.Errorf("limit must be non-negative")
				}
				f.Limit = *body.Limit
			}
			if body.Offset != nil {
				if *body.Offset < 0 {
					return f, fmt.Errorf("offset must be non-negative")
				}
				f.Offset = *body.Offset
			}
			if body.DryRun != nil {
				f.DryRun = *body.DryRun
			}
			if body.Keep != nil {
				f.Keep = *body.Keep
			}
		}
	}

	q := r.URL.Query()
	if v := strings.TrimSpace(q.Get("service")); v != "" {
		f.Service = v
	}
	if v := strings.TrimSpace(q.Get("error")); v != "" {
		f.Error = v
	}
	if v := strings.TrimSpace(q.Get("event_id")); v != "" {
		f.EventID = v
	}
	if v := strings.TrimSpace(q.Get("since")); v != "" {
		sinceStr = v
	}
	if v := strings.TrimSpace(q.Get("until")); v != "" {
		untilStr = v
	}
	if v := strings.TrimSpace(q.Get("cursor")); v != "" {
		cursorStr = v
	}
	if v := strings.TrimSpace(q.Get("limit")); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return f, fmt.Errorf("invalid limit %q", v)
		}
		f.Limit = n
	}
	if v := strings.TrimSpace(q.Get("offset")); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return f, fmt.Errorf("invalid offset %q", v)
		}
		f.Offset = n
	}
	if v := strings.TrimSpace(q.Get("dry_run")); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return f, fmt.Errorf("invalid dry_run %q", v)
		}
		f.DryRun = b
	}
	if v := strings.TrimSpace(q.Get("keep")); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return f, fmt.Errorf("invalid keep %q", v)
		}
		f.Keep = b
	}

	if cursorStr != "" {
		offset, err := decodeDLQCursor(cursorStr)
		if err != nil {
			return f, err
		}
		f.Offset = offset
	}
	if sinceStr != "" {
		ts, err := parseDLQTimestamp(sinceStr)
		if err != nil {
			return f, fmt.Errorf("invalid since timestamp %q", sinceStr)
		}
		f.Since = &ts
	}
	if untilStr != "" {
		ts, err := parseDLQTimestamp(untilStr)
		if err != nil {
			return f, fmt.Errorf("invalid until timestamp %q", untilStr)
		}
		f.Until = &ts
	}
	if f.Limit == 0 && defaultLimit > 0 {
		f.Limit = defaultLimit
	}
	if maxLimit > 0 && f.Limit > maxLimit {
		f.Limit = maxLimit
	}

	return f, nil
}

func resolveDLQScope(r *http.Request) (*publichttp.AuthorizedCollector, bool) {
	if isCanonicalCollectorRoute(r) {
		scope, ok := canonicalCollectorScope(r)
		if !ok {
			return nil, false
		}
		return &scope, true
	}
	if ac := auth.GetAuthContext(r.Context()); ac != nil && len(ac.CollectorGrants) > 0 {
		scope, ok := authorizedBatchScope(r.Context())
		if !ok {
			return nil, false
		}
		return &scope, true
	}
	return nil, true
}

func (s *collectorState) scanDLQRecords(scope *publichttp.AuthorizedCollector, filter dlqFilter) ([]parsedDLQRecord, bool, error) {
	s.dlqMu.Lock()
	defer s.dlqMu.Unlock()
	return s.scanDLQRecordsLocked(scope, filter)
}

func (s *collectorState) scanDLQRecordsLocked(scope *publichttp.AuthorizedCollector, filter dlqFilter) ([]parsedDLQRecord, bool, error) {
	dlqPath := strings.TrimSpace(s.config().dlqPath)
	if dlqPath == "" {
		return nil, false, os.ErrNotExist
	}
	file, err := os.Open(dlqPath)
	if err != nil {
		return nil, false, err
	}
	defer file.Close()

	var out []parsedDLQRecord
	sc := bufio.NewScanner(file)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	lineIdx := 0
	matched := 0
	hasMore := false
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		rec := parseDLQLine(line, lineIdx)
		lineIdx++
		if !rec.matchesScope(scope) || !filter.matches(rec) {
			continue
		}
		if matched < filter.Offset {
			matched++
			continue
		}
		if filter.Limit > 0 && len(out) >= filter.Limit {
			hasMore = true
			break
		}
		out = append(out, rec)
		matched++
	}
	if err := sc.Err(); err != nil {
		return nil, false, err
	}
	return out, hasMore, nil
}

func (s *collectorState) findDLQRecordByID(scope *publichttp.AuthorizedCollector, id string) (parsedDLQRecord, bool, error) {
	s.dlqMu.Lock()
	defer s.dlqMu.Unlock()

	dlqPath := strings.TrimSpace(s.config().dlqPath)
	if dlqPath == "" {
		return parsedDLQRecord{}, false, os.ErrNotExist
	}
	file, err := os.Open(dlqPath)
	if err != nil {
		return parsedDLQRecord{}, false, err
	}
	defer file.Close()

	sc := bufio.NewScanner(file)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	lineIdx := 0
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		rec := parseDLQLine(line, lineIdx)
		lineIdx++
		if !rec.matchesScope(scope) {
			continue
		}
		if rec.matchesID(id) {
			return rec, true, nil
		}
	}
	if err := sc.Err(); err != nil {
		return parsedDLQRecord{}, false, err
	}
	return parsedDLQRecord{}, false, nil
}

// removeDLQRecordsAtomic streams the current DLQ file and atomically rewrites
// it without records matching shouldRemove, coordinating with Processor.RewriteDLQ
// under processorMu.RLock and dlqMu.Lock.
func (s *collectorState) removeDLQRecordsAtomic(scope *publichttp.AuthorizedCollector, shouldRemove func(parsedDLQRecord) bool) (int, error, error) {
	s.processorMu.RLock()
	defer s.processorMu.RUnlock()
	s.dlqMu.Lock()
	defer s.dlqMu.Unlock()

	removed := 0
	var readErr error
	rewrite := func() (bool, error) {
		dlqPath := strings.TrimSpace(s.config().dlqPath)
		if dlqPath == "" {
			readErr = os.ErrNotExist
			return false, os.ErrNotExist
		}
		src, err := os.Open(dlqPath)
		if err != nil {
			readErr = err
			return false, err
		}
		defer src.Close()

		dir := filepath.Dir(dlqPath)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return false, err
		}
		tmp, err := os.CreateTemp(dir, filepath.Base(dlqPath)+".tmp-*")
		if err != nil {
			return false, err
		}
		tmpName := tmp.Name()
		defer os.Remove(tmpName)

		bw := bufio.NewWriter(tmp)
		sc := bufio.NewScanner(src)
		sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
		lineIdx := 0
		removed = 0
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if line == "" {
				continue
			}
			rec := parseDLQLine(line, lineIdx)
			lineIdx++
			if rec.matchesScope(scope) && shouldRemove(rec) {
				removed++
				continue
			}
			if _, err := bw.WriteString(line); err != nil {
				_ = tmp.Close()
				return false, err
			}
			if err := bw.WriteByte('\n'); err != nil {
				_ = tmp.Close()
				return false, err
			}
		}
		if err := sc.Err(); err != nil {
			_ = tmp.Close()
			readErr = err
			return false, err
		}
		if removed == 0 {
			_ = tmp.Close()
			return false, nil
		}
		if err := bw.Flush(); err != nil {
			_ = tmp.Close()
			return false, err
		}
		if err := tmp.Close(); err != nil {
			return false, err
		}
		if err := src.Close(); err != nil {
			return false, err
		}
		return true, os.Rename(tmpName, dlqPath)
	}

	var rewriteErr error
	if s.processor != nil {
		rewriteErr = s.processor.RewriteDLQ(rewrite)
	} else {
		_, rewriteErr = rewrite()
	}
	return removed, readErr, rewriteErr
}

// replayFilter represents validated structured filter criteria for POST /replay.
type replayFilter struct {
	Fields map[string]string
	Since  *time.Time
	Until  *time.Time
}

var allowedReplayFilterFields = map[string]bool{
	"service":                  true,
	"event":                    true,
	"event_id":                 true,
	"level":                    true,
	"kind":                     true,
	"outcome":                  true,
	"tenant_id":                true,
	"user_id":                  true,
	collectorOwnershipColumn:   true,
	environmentOwnershipColumn: true,
}

func parseReplayFilter(raw json.RawMessage) (replayFilter, error) {
	rf := replayFilter{Fields: make(map[string]string)}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return rf, nil
	}

	switch trimmed[0] {
	case '"':
		var expr string
		if err := json.Unmarshal(trimmed, &expr); err != nil {
			return rf, fmt.Errorf("invalid filter string: %w", err)
		}
		expr = strings.TrimSpace(expr)
		if expr == "" {
			return rf, nil
		}
		// Split on commas or whitespace.
		parts := strings.FieldsFunc(expr, func(r rune) bool {
			return r == ',' || r == ' ' || r == '\t' || r == '\n'
		})
		for _, part := range parts {
			part = strings.TrimSpace(part)
			if part == "" || strings.EqualFold(part, "AND") {
				continue
			}
			k, v, ok := strings.Cut(part, "=")
			if !ok {
				return rf, fmt.Errorf("invalid filter expression %q: expected key=value", part)
			}
			k = strings.TrimSpace(k)
			v = strings.TrimSpace(v)
			if k == "" || v == "" {
				return rf, fmt.Errorf("invalid filter expression %q: empty key or value", part)
			}
			if err := rf.addField(k, v); err != nil {
				return rf, err
			}
		}
		return rf, nil
	case '{':
		var obj map[string]any
		if err := json.Unmarshal(trimmed, &obj); err != nil {
			return rf, fmt.Errorf("invalid filter object: %w", err)
		}
		for k, val := range obj {
			s, ok := val.(string)
			if !ok {
				return rf, fmt.Errorf("filter field %q must be a string", k)
			}
			s = strings.TrimSpace(s)
			if s == "" {
				continue
			}
			if err := rf.addField(strings.TrimSpace(k), s); err != nil {
				return rf, err
			}
		}
		return rf, nil
	default:
		return rf, errors.New("filter must be a string or JSON object")
	}
}

func (f *replayFilter) addField(key, value string) error {
	switch key {
	case "since":
		ts, err := parseDLQTimestamp(value)
		if err != nil {
			return fmt.Errorf("invalid since timestamp %q", value)
		}
		f.Since = &ts
		return nil
	case "until":
		ts, err := parseDLQTimestamp(value)
		if err != nil {
			return fmt.Errorf("invalid until timestamp %q", value)
		}
		f.Until = &ts
		return nil
	default:
		if !allowedReplayFilterFields[key] {
			return fmt.Errorf("unsupported filter field %q", key)
		}
		f.Fields[key] = value
		return nil
	}
}

func (f replayFilter) isEmpty() bool {
	return len(f.Fields) == 0 && f.Since == nil && f.Until == nil
}

func (f replayFilter) matchesEvent(raw []byte) bool {
	if f.isEmpty() {
		return true
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return false
	}
	for k, want := range f.Fields {
		if stringField(obj, k) != want {
			return false
		}
	}
	if f.Since != nil || f.Until != nil {
		tsStr := stringField(obj, "timestamp")
		if tsStr == "" {
			return false
		}
		ts, err := parseDLQTimestamp(tsStr)
		if err != nil {
			return false
		}
		if f.Since != nil && ts.Before(*f.Since) {
			return false
		}
		if f.Until != nil && ts.After(*f.Until) {
			return false
		}
	}
	return true
}

func parseReplayEvents(items []json.RawMessage) ([][]byte, error) {
	out := make([][]byte, 0, len(items))
	for i, item := range items {
		trimmed := bytes.TrimSpace(item)
		if len(trimmed) == 0 {
			continue
		}
		switch trimmed[0] {
		case '{':
			out = append(out, append([]byte(nil), trimmed...))
		case '"', '[':
			var raw []byte
			if err := json.Unmarshal(trimmed, &raw); err != nil {
				return nil, fmt.Errorf("events[%d]: %w", i, err)
			}
			out = append(out, raw)
		default:
			return nil, fmt.Errorf("events[%d]: expected JSON object or byte payload", i)
		}
	}
	return out, nil
}
