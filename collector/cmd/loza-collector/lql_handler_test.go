package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/database"
	publichttp "github.com/astraive/loza/collector/server/http"
)

func TestHandleLQLQueryLimitHandling(t *testing.T) {
	tests := []struct {
		name      string
		limit     int
		wantLimit int
	}{
		{name: "min valid limit 1", limit: 1, wantLimit: 1},
		{name: "mid valid limit 10", limit: 10, wantLimit: 10},
		{name: "max valid limit 1000", limit: 1000, wantLimit: 1000},
		{name: "zero limit clamps to 1000", limit: 0, wantLimit: 1000},
		{name: "negative limit clamps to 1000", limit: -5, wantLimit: 1000},
		{name: "above max limit clamps to 1000", limit: 5000, wantLimit: 1000},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			connection := &fakeDatabaseConnection{
				info: database.Metadata{Name: "analytics", Backend: "duckdb"},
			}
			state := &collectorState{
				cfg: collectorConfig{
					authEnabled:         false,
					databaseConnections: []databaseConnectionConfig{{name: "analytics", queryTimeout: time.Second}},
				},
				databaseConnections: map[string]database.Connection{"analytics": connection},
				lqlCompiler:         fakeLQLCompiler{},
			}

			body := fmt.Sprintf(`{"connection":"analytics","query":"from events","limit":%d}`, tt.limit)
			request := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(body))
			request = request.WithContext(publichttp.WithAuthorizedCollector(request.Context(), "acme", "prod"))
			recorder := httptest.NewRecorder()

			state.HandleLQLQuery(recorder, request)

			if recorder.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
			}
			if connection.queries != 1 {
				t.Fatalf("connection queries = %d, want 1", connection.queries)
			}
			if connection.lastLimit != tt.wantLimit {
				t.Fatalf("connection limit = %d, want %d", connection.lastLimit, tt.wantLimit)
			}

			var payload struct {
				Connection string           `json:"connection"`
				Backend    string           `json:"backend"`
				Columns    []string         `json:"columns"`
				Rows       []map[string]any `json:"rows"`
				RowCount   int              `json:"row_count"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
				t.Fatalf("decode response JSON: %v (raw=%q)", err, recorder.Body.String())
			}
			if payload.Connection != "analytics" || payload.Backend != "duckdb" {
				t.Fatalf("unexpected connection/backend: %+v", payload)
			}
			if payload.RowCount != 1 || len(payload.Rows) != 1 || payload.Rows[0]["value"] != "ok" {
				t.Fatalf("unexpected rows payload: %+v", payload)
			}
		})
	}
}

func TestHandleLQLQueryRespectsStricterPlanLimit(t *testing.T) {
	connection := &fakeDatabaseConnection{
		info: database.Metadata{Name: "analytics", Backend: "duckdb"},
	}
	state := &collectorState{
		cfg: collectorConfig{
			authEnabled:         false,
			databaseConnections: []databaseConnectionConfig{{name: "analytics", queryTimeout: time.Second}},
		},
		databaseConnections: map[string]database.Connection{"analytics": connection},
		lqlCompiler:         fakeLQLCompiler{planLimit: 3},
	}

	request := httptest.NewRequest(http.MethodPost, "/lql/query", strings.NewReader(`{"connection":"analytics","query":"from events","limit":50}`))
	request = request.WithContext(publichttp.WithAuthorizedCollector(request.Context(), "acme", "prod"))
	recorder := httptest.NewRecorder()

	state.HandleLQLQuery(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", recorder.Code, recorder.Body.String())
	}
	if connection.queries != 1 {
		t.Fatalf("connection queries = %d, want 1", connection.queries)
	}
	if connection.lastLimit != 3 {
		t.Fatalf("connection limit = %d, want plan limit 3", connection.lastLimit)
	}
}
