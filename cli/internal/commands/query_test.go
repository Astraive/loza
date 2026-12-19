package commands

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/astraive/loza/cli/internal/config"
)

func TestPrintCSVEscapesSpecialCharacters(t *testing.T) {
	result := []byte(`{"columns":["id","message"],"rows":[["1","hello, world"],["2","say \"hi\"\nnext line"]]}`)

	out, err := captureStdout(t, func() error {
		return printCSV(result)
	})
	if err != nil {
		t.Fatalf("printCSV: %v", err)
	}

	records, err := csv.NewReader(strings.NewReader(out)).ReadAll()
	if err != nil {
		t.Fatalf("parse CSV output (output %q): %v", out, err)
	}

	want := [][]string{
		{"id", "message"},
		{"1", "hello, world"},
		{"2", "say \"hi\"\nnext line"},
	}
	if len(records) != len(want) {
		t.Fatalf("got %d records, want %d: %#v", len(records), len(want), records)
	}
	for i := range want {
		if len(records[i]) != len(want[i]) {
			t.Fatalf("record %d has %d columns, want %d: %#v", i, len(records[i]), len(want[i]), records[i])
		}
		for j := range want[i] {
			if records[i][j] != want[i][j] {
				t.Errorf("record %d column %d = %q, want %q", i, j, records[i][j], want[i][j])
			}
		}
	}
}

func TestParseQueryParameterLargeIntegerKeepsPrecision(t *testing.T) {
	// 12345678901234567890 is beyond int64; ParseFloat rounds it to 12345678901234567168.
	const raw = "12345678901234567890"

	_, value, err := parseQueryParameter("id=" + raw)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	num, ok := value.(json.Number)
	if !ok {
		t.Fatalf("value type = %T, want json.Number preserving exact digits", value)
	}
	if num.String() != raw {
		t.Fatalf("value = %s, want %s", num.String(), raw)
	}
	encoded, err := json.Marshal(map[string]any{"value": value})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(encoded), `"value":`+raw) {
		t.Fatalf("marshaled value lost precision: %s", encoded)
	}
}

func TestParseQueryParameterLargeIntegerVariants(t *testing.T) {
	tests := []struct {
		raw  string
		want string
	}{
		{"n=9223372036854775808", "9223372036854775808"},   // int64 max + 1
		{"n=-9223372036854775809", "-9223372036854775809"}, // int64 min - 1
		{"n=+12345678901234567890", "12345678901234567890"},
		{"n=00012345678901234567890", "12345678901234567890"},
	}
	for _, tt := range tests {
		t.Run(tt.raw, func(t *testing.T) {
			_, value, err := parseQueryParameter(tt.raw)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			num, ok := value.(json.Number)
			if !ok {
				t.Fatalf("value type = %T, want json.Number", value)
			}
			if num.String() != tt.want {
				t.Fatalf("value = %s, want %s", num.String(), tt.want)
			}
		})
	}
}

func TestParseQueryParameterKeepsExistingTypes(t *testing.T) {
	tests := []struct {
		raw  string
		want any
	}{
		{"n=42", int64(42)},
		{"f=1.5", 1.5},
		{"b=true", true},
		{"z=null", nil},
		{"s=hello", "hello"},
	}
	for _, tt := range tests {
		t.Run(tt.raw, func(t *testing.T) {
			_, value, err := parseQueryParameter(tt.raw)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if !reflect.DeepEqual(value, tt.want) {
				t.Fatalf("value = %#v (%T), want %#v", value, value, tt.want)
			}
		})
	}
}

func TestQueryCommandSendsExactLargeInteger(t *testing.T) {
	const raw = "12345678901234567890"
	var body string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/collectors/default/lql/query" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		if r.Header.Get("X-Loza-Env") != "default" {
			t.Fatalf("X-Loza-Env = %q, want default", r.Header.Get("X-Loza-Env"))
		}
		b, _ := io.ReadAll(r.Body)
		body = string(b)
		_, _ = w.Write([]byte(`{"columns":[],"rows":[]}`))
	}))
	defer srv.Close()

	cfg := config.Config{CollectorURL: srv.URL}
	if _, err := captureStdout(t, func() error {
		return QueryCommand(context.Background(), cfg, []string{
			"-q", "FROM events", "--param", "id=" + raw, "--format", "json",
		})
	}); err != nil {
		t.Fatalf("query: %v", err)
	}

	var payload struct {
		Parameters map[string]struct {
			Type  string          `json:"type"`
			Value json.RawMessage `json:"value"`
		} `json:"parameters"`
	}
	if err := json.Unmarshal([]byte(body), &payload); err != nil {
		t.Fatalf("decode request body %q: %v", body, err)
	}
	param, ok := payload.Parameters["id"]
	if !ok {
		t.Fatalf("missing id parameter in %s", body)
	}
	if param.Type != "int" {
		t.Fatalf("parameter type = %q, want int", param.Type)
	}
	if string(param.Value) != raw {
		t.Fatalf("wire value = %s, want %s (precision lost)", param.Value, raw)
	}
}

func TestDocumentedQueryExamplesPrintJSON(t *testing.T) {
	const response = `{"columns":["service"],"rows":[["payment-service"]]}`
	tests := []struct {
		name  string
		args  []string
		path  string
		query string
	}{
		{
			name:  "LQL basic",
			args:  []string{"-q", "FROM events", "--limit", "10", "--format", "json"},
			path:  "/collectors/default/lql/query",
			query: "FROM events",
		},
		{
			name: "LQL summarize",
			args: []string{
				"-q",
				"FROM events | summarize count() by service | sort count desc",
				"--limit", "10", "--format", "json",
			},
			path:  "/collectors/default/lql/query",
			query: "FROM events | summarize count() by service | sort count desc",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotBody string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != tt.path {
					t.Errorf("request path = %q, want %q", r.URL.Path, tt.path)
				}
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Errorf("read query request: %v", err)
				}
				gotBody = string(body)
				_, _ = w.Write([]byte(response))
			}))
			defer srv.Close()

			out, err := captureStdout(t, func() error {
				return QueryCommand(context.Background(), config.Config{CollectorURL: srv.URL}, tt.args)
			})
			if err != nil {
				t.Fatalf("query: %v", err)
			}
			if out != response+"\n" {
				t.Fatalf("query output = %q, want %q", out, response+"\n")
			}
			if !strings.Contains(gotBody, tt.query) {
				t.Fatalf("request body %q does not contain query %q", gotBody, tt.query)
			}
		})
	}

	t.Run("raw SQL fails fast with LQL migration error", func(t *testing.T) {
		called := false
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			called = true
			w.WriteHeader(http.StatusBadRequest)
		}))
		defer srv.Close()

		err := QueryCommand(context.Background(), config.Config{CollectorURL: srv.URL}, []string{
			"-q", "SELECT service, count(*) FROM events GROUP BY service",
			"--raw-sql", "--engine", "duckdb", "--format", "json",
		})
		if err == nil {
			t.Fatal("expected --raw-sql to fail fast with deprecation error")
		}
		if called {
			t.Fatal("--raw-sql must fail fast without calling collector")
		}
		if !strings.Contains(err.Error(), "LQL") || !strings.Contains(err.Error(), "deprecated") {
			t.Fatalf("expected deprecation error pointing to LQL, got: %v", err)
		}
	})
}

func TestQueryCommandTruncationWarningToStderr(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"columns":["event_id"],"rows":[{"event_id":"evt_1"},{"event_id":"evt_2"}],"row_count":2,"truncated":true,"has_more":true,"next_cursor":"tok_page_2"}`))
	}))
	defer srv.Close()

	var stdout string
	stderr, err := captureStderr(t, func() error {
		var runErr error
		stdout, runErr = captureStdout(t, func() error {
			return QueryCommand(context.Background(), config.Config{CollectorURL: srv.URL}, []string{
				"-q", "from events", "--limit", "2", "--format", "ndjson",
			})
		})
		return runErr
	})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if !strings.Contains(stderr, "truncated") || !strings.Contains(stderr, "tok_page_2") || !strings.Contains(stderr, "--all") {
		t.Fatalf("expected truncation warning with cursor and --all on stderr, got: %q", stderr)
	}
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 ndjson lines on stdout, got %d: %q", len(lines), stdout)
	}
}

func TestQueryCommandPaginationAllTimeWindowAndOutputFile(t *testing.T) {
	var seenCursors []string
	var seenQuery string
	var seenParams map[string]struct {
		Type  string `json:"type"`
		Value string `json:"value"`
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Query      string `json:"query"`
			Cursor     string `json:"cursor"`
			Parameters map[string]struct {
				Type  string `json:"type"`
				Value string `json:"value"`
			} `json:"parameters"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode: %v", err)
		}
		seenQuery = req.Query
		seenParams = req.Parameters
		seenCursors = append(seenCursors, req.Cursor)
		switch req.Cursor {
		case "":
			_, _ = w.Write([]byte(`{"columns":["event_id"],"rows":[{"event_id":"evt_1"}],"row_count":1,"truncated":true,"has_more":true,"next_cursor":"c2"}`))
		case "c2":
			_, _ = w.Write([]byte(`{"columns":["event_id"],"rows":[{"event_id":"evt_2"}],"row_count":1,"truncated":false,"has_more":false}`))
		default:
			t.Fatalf("unexpected cursor %q", req.Cursor)
		}
	}))
	defer srv.Close()

	outPath := filepath.Join(t.TempDir(), "out.ndjson")
	stderr, err := captureStderr(t, func() error {
		return QueryCommand(context.Background(), config.Config{CollectorURL: srv.URL}, []string{
			"-q", "from events | where level == 'error'",
			"--since", "2026-01-01T00:00:00Z",
			"--until", "2026-01-01T01:00:00Z",
			"--all",
			"--format", "ndjson",
			"-o", outPath,
		})
	})
	if err != nil {
		t.Fatalf("query --all: %v", err)
	}
	if stderr != "" {
		t.Fatalf("expected no truncation warning with --all, got stderr=%q", stderr)
	}
	if !reflect.DeepEqual(seenCursors, []string{"", "c2"}) {
		t.Fatalf("cursors = %#v, want [\"\", \"c2\"]", seenCursors)
	}
	if !strings.Contains(seenQuery, "$loza_since") || !strings.Contains(seenQuery, "$loza_until") {
		t.Fatalf("expected bound parameters in query, got %q", seenQuery)
	}
	if strings.Contains(seenQuery, "2026-01-01") {
		t.Fatalf("timestamps must be bound parameters, not interpolated into query: %q", seenQuery)
	}
	if seenParams["loza_since"].Type != "timestamp" || seenParams["loza_until"].Type != "timestamp" {
		t.Fatalf("expected timestamp parameter types, got %+v", seenParams)
	}
	raw, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("read output file: %v", err)
	}
	want := "{\"event_id\":\"evt_1\"}\n{\"event_id\":\"evt_2\"}\n"
	if string(raw) != want {
		t.Fatalf("output file = %q, want %q", string(raw), want)
	}
}

func TestQueryCommandRejectsRemovedRawSQLAndSecretFlags(t *testing.T) {
	requested := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requested = true
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	for _, args := range [][]string{
		{"-q", "SELECT * FROM events", "--raw-sql"},
		{"-q", "FROM events", "--engine", "duckdb"},
		{"-q", "FROM events", "--api-key", "secret"},
		{"-q", "FROM events", "--password", "secret"},
	} {
		err := QueryCommand(context.Background(), config.Config{CollectorURL: srv.URL}, args)
		if err == nil {
			t.Fatalf("expected args %v to fail", args)
		}
	}
	if requested {
		t.Fatal("rejected flags must fail locally without sending a request to the collector")
	}
}

func TestQueryCommandSupportsLQL051FlagsAndParamString(t *testing.T) {
	var gotPath, gotEnv, gotService string
	var gotPayload map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotEnv = r.Header.Get("X-Loza-Env")
		gotService = r.Header.Get("X-Loza-Service")
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &gotPayload)
		_, _ = w.Write([]byte(`{"columns":["event_id"],"rows":[]}`))
	}))
	defer srv.Close()

	dsn := "loza://" + strings.TrimPrefix(srv.URL, "http://") + "/orders?env=staging&service=billing"
	_, err := captureStdout(t, func() error {
		return QueryCommand(context.Background(), config.Config{CollectorURL: "http://127.0.0.1:1"}, []string{
			"--dsn", dsn,
			"--env", "production",
			"--database-connection", "analytics",
			"--param-string", "code=42",
			"-q", "from events | where code = $code | limit 5",
			"--limit", "5",
			"--format", "json",
		})
	})
	if err != nil {
		t.Fatalf("QueryCommand: %v", err)
	}
	if gotPath != "/collectors/orders/lql/query" {
		t.Fatalf("path = %q, want /collectors/orders/lql/query", gotPath)
	}
	if gotEnv != "production" {
		t.Errorf("X-Loza-Env = %q, want production (--env overrides DSN)", gotEnv)
	}
	if gotService != "billing" {
		t.Errorf("X-Loza-Service = %q, want billing (from DSN)", gotService)
	}
	if gotPayload["connection"] != "analytics" {
		t.Errorf("connection = %#v, want analytics", gotPayload["connection"])
	}
	params, _ := gotPayload["parameters"].(map[string]any)
	codeParam, _ := params["code"].(map[string]any)
	if codeParam["type"] != "string" || codeParam["value"] != "42" {
		t.Errorf("param-string code = %#v, want string \"42\"", codeParam)
	}
}
