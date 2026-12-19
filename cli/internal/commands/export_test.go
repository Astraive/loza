package commands

import (
	"encoding/csv"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/astraive/loza/cli/internal/config"
)

func TestExportMultiPageNDJSONCSVAndJSON(t *testing.T) {
	makeServer := func(t *testing.T) *httptest.Server {
		t.Helper()
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/collectors/default/lql/query" {
				t.Fatalf("unexpected path %s", r.URL.Path)
			}
			var req struct {
				Query  string `json:"query"`
				Limit  int    `json:"limit"`
				Cursor string `json:"cursor"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatalf("decode: %v", err)
			}
			switch req.Cursor {
			case "":
				_, _ = w.Write([]byte(`{"columns":["event_id","level"],"rows":[{"event_id":"evt_1","level":"error"},{"event_id":"evt_2","level":"error"}],"row_count":2,"truncated":true,"has_more":true,"next_cursor":"page2"}`))
			case "page2":
				_, _ = w.Write([]byte(`{"columns":["event_id","level"],"rows":[{"event_id":"evt_3","level":"warn"}],"row_count":1,"truncated":false,"has_more":false}`))
			default:
				t.Fatalf("unexpected cursor %q", req.Cursor)
			}
		}))
	}

	t.Run("ndjson", func(t *testing.T) {
		srv := makeServer(t)
		defer srv.Close()
		out := filepath.Join(t.TempDir(), "events.ndjson")
		err := ExportCommand(config.Config{CollectorURL: srv.URL}, []string{
			"-q", "from events | where level == 'error'", "--limit", "2", "--format", "ndjson", "-o", out,
		})
		if err != nil {
			t.Fatalf("export ndjson: %v", err)
		}
		raw, err := os.ReadFile(out)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
		if len(lines) != 3 {
			t.Fatalf("got %d lines, want 3: %q", len(lines), string(raw))
		}
		for i, line := range lines {
			var obj map[string]any
			if err := json.Unmarshal([]byte(line), &obj); err != nil {
				t.Fatalf("line %d invalid JSON %q: %v", i, line, err)
			}
			if _, hasEnvelope := obj["columns"]; hasEnvelope {
				t.Fatalf("line %d contains raw HTTP envelope instead of event row: %q", i, line)
			}
		}
	})

	t.Run("csv", func(t *testing.T) {
		srv := makeServer(t)
		defer srv.Close()
		out := filepath.Join(t.TempDir(), "events.csv")
		err := ExportCommand(config.Config{CollectorURL: srv.URL}, []string{
			"-q", "from events", "--limit", "2", "--format", "csv", "-o", out,
		})
		if err != nil {
			t.Fatalf("export csv: %v", err)
		}
		raw, err := os.ReadFile(out)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		records, err := csv.NewReader(strings.NewReader(string(raw))).ReadAll()
		if err != nil {
			t.Fatalf("parse csv: %v", err)
		}
		if len(records) != 4 {
			t.Fatalf("got %d csv records (header + 3 rows), want 4: %#v", len(records), records)
		}
		if records[0][0] != "event_id" || records[0][1] != "level" {
			t.Fatalf("unexpected csv header: %#v", records[0])
		}
		if records[3][0] != "evt_3" || records[3][1] != "warn" {
			t.Fatalf("unexpected last csv row: %#v", records[3])
		}
	})

	t.Run("json", func(t *testing.T) {
		srv := makeServer(t)
		defer srv.Close()
		out := filepath.Join(t.TempDir(), "events.json")
		err := ExportCommand(config.Config{CollectorURL: srv.URL}, []string{
			"--table", "events", "--limit", "2", "--format", "json", "-o", out,
		})
		if err != nil {
			t.Fatalf("export json: %v", err)
		}
		raw, err := os.ReadFile(out)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		var rows []map[string]any
		if err := json.Unmarshal(raw, &rows); err != nil {
			t.Fatalf("parse json array: %v", err)
		}
		if len(rows) != 3 || rows[2]["event_id"] != "evt_3" {
			t.Fatalf("unexpected json rows: %#v", rows)
		}
	})
}

func TestExportMaxRowsAndTimeWindowAndParquetRejection(t *testing.T) {
	t.Run("max-rows caps total exported rows", func(t *testing.T) {
		calls := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls++
			_, _ = w.Write([]byte(`{"columns":["event_id"],"rows":[{"event_id":"evt_1"},{"event_id":"evt_2"}],"row_count":2,"truncated":true,"has_more":true,"next_cursor":"next"}`))
		}))
		defer srv.Close()

		out := filepath.Join(t.TempDir(), "capped.ndjson")
		err := ExportCommand(config.Config{CollectorURL: srv.URL}, []string{
			"-q", "from events", "--limit", "2", "--max-rows", "1", "-o", out,
		})
		if err != nil {
			t.Fatalf("export --max-rows: %v", err)
		}
		if calls != 1 {
			t.Fatalf("calls = %d, want 1", calls)
		}
		raw, _ := os.ReadFile(out)
		lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
		if len(lines) != 1 {
			t.Fatalf("got %d rows, want 1: %q", len(lines), string(raw))
		}
	})

	t.Run("since and until use bound LQL timestamp parameters", func(t *testing.T) {
		var gotQuery string
		var gotParams map[string]struct {
			Type  string `json:"type"`
			Value string `json:"value"`
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				Query      string `json:"query"`
				Parameters map[string]struct {
					Type  string `json:"type"`
					Value string `json:"value"`
				} `json:"parameters"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatalf("decode: %v", err)
			}
			gotQuery = req.Query
			gotParams = req.Parameters
			_, _ = w.Write([]byte(`{"columns":["event_id"],"rows":[],"row_count":0,"truncated":false,"has_more":false}`))
		}))
		defer srv.Close()

		out := filepath.Join(t.TempDir(), "window.ndjson")
		err := ExportCommand(config.Config{CollectorURL: srv.URL}, []string{
			"-q", "from events | where level == $lvl",
			"--param", "lvl=error",
			"--since", "1h",
			"--until", "5m",
			"-o", out,
		})
		if err != nil {
			t.Fatalf("export with time window: %v", err)
		}
		if !strings.Contains(gotQuery, "where timestamp >= $loza_since") || !strings.Contains(gotQuery, "where timestamp <= $loza_until") {
			t.Fatalf("unexpected rewritten query: %q", gotQuery)
		}
		if gotParams["loza_since"].Type != "timestamp" || gotParams["loza_until"].Type != "timestamp" || gotParams["lvl"].Value != "error" {
			t.Fatalf("unexpected bound parameters: %+v", gotParams)
		}
	})

	t.Run("parquet returns explicit message directing users to ndjson or csv", func(t *testing.T) {
		err := ExportCommand(config.Config{CollectorURL: "http://127.0.0.1:1"}, []string{
			"--format", "parquet",
		})
		if err == nil {
			t.Fatal("expected parquet export to fail")
		}
		if !strings.Contains(err.Error(), "ndjson") || !strings.Contains(err.Error(), "csv") {
			t.Fatalf("expected parquet error to mention ndjson and csv, got: %v", err)
		}
	})
}
