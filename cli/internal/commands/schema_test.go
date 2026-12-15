package commands

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/astraive/loza/cli/internal/config"
)

// TestSchemaMutationDispatch verifies that the "diff" and "publish" subcommands
// dispatch through their explicit operation functions to the correct collector
// endpoint with the constructed payload. Previously the operation was selected
// by a string path whose switch had an unreachable default branch.
func TestSchemaMutationDispatch(t *testing.T) {
	tests := []struct {
		name        string
		args        []string
		wantPath    string
		wantVersion string
	}{
		{
			name:        "diff",
			args:        []string{"diff", "--schema-version", "v1.2.3"},
			wantPath:    "/collectors/default/schema/diff",
			wantVersion: "v1.2.3",
		},
		{
			name:        "publish",
			args:        []string{"publish", "--schema-version", "v2.0.0"},
			wantPath:    "/collectors/default/schema/publish",
			wantVersion: "v2.0.0",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotPath, gotMethod, gotBody string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotPath = r.URL.Path
				gotMethod = r.Method
				body, _ := io.ReadAll(r.Body)
				gotBody = string(body)
				_, _ = w.Write([]byte(`{"ok":true}`))
			}))
			defer srv.Close()

			cfg := config.Config{CollectorURL: srv.URL}
			if err := SchemaCommand(cfg, tt.args); err != nil {
				t.Fatalf("schema %s: %v", tt.name, err)
			}

			if gotPath != tt.wantPath {
				t.Fatalf("expected path %s, got %s", tt.wantPath, gotPath)
			}
			if gotMethod != http.MethodPost {
				t.Fatalf("expected method %s, got %s", http.MethodPost, gotMethod)
			}
			if !strings.Contains(gotBody, `"schema_version":"`+tt.wantVersion+`"`) {
				t.Fatalf("expected payload with schema_version %s, got %s", tt.wantVersion, gotBody)
			}
		})
	}
}

// TestSchemaDocumentedFlagsAreParserSupported checks the CLI syntax documented
// by the schema guides without contacting a collector or reading event files.
func TestSchemaDocumentedFlagsAreParserSupported(t *testing.T) {
	err := SchemaCommand(config.Config{}, []string{"validate", "--strict"})
	if err == nil || strings.Contains(err.Error(), "flag provided but not defined") {
		t.Errorf("schema validate --strict did not reach post-parse validation: %v", err)
	}

	err = runSchemaMutation(context.Background(), config.Config{}, func(context.Context, string, []byte) ([]byte, error) {
		return nil, nil
	}, []string{"--schema-version", "v1", "--event-version", "v1", "--required", "event_id,event"})
	if err != nil {
		t.Errorf("schema diff supported flags: %v", err)
	}

	payloadPath := filepath.Join(t.TempDir(), "schema.json")
	wantPayload := []byte(`{"schema_version":"v1"}`)
	if err := os.WriteFile(payloadPath, wantPayload, 0o600); err != nil {
		t.Fatal(err)
	}
	var gotPayload []byte
	err = runSchemaMutation(context.Background(), config.Config{}, func(_ context.Context, _ string, payload []byte) ([]byte, error) {
		gotPayload = payload
		return nil, nil
	}, []string{"--file", payloadPath})
	if err != nil {
		t.Errorf("schema diff --file: %v", err)
	}
	if string(gotPayload) != string(wantPayload) {
		t.Errorf("schema diff --file payload = %s, want %s", gotPayload, wantPayload)
	}

	for _, args := range [][]string{
		{"validate", "--file", "event.json"},
		{"validate", "--schema-version", "v1"},
		{"diff", "--from", "v1", "--to", "v2"},
	} {
		if err := SchemaCommand(config.Config{}, args); err == nil || !strings.Contains(err.Error(), "flag provided but not defined") {
			t.Errorf("schema %v: expected unsupported flag parse error, got %v", args, err)
		}
	}
}

// TestRunSchemaMutationDoesNotSwallowOperationError verifies that an error
// returned by the selected operation is propagated to the caller.
func TestRunSchemaMutationDoesNotSwallowOperationError(t *testing.T) {
	wantErr := context.DeadlineExceeded
	err := runSchemaMutation(context.Background(), config.Config{}, func(context.Context, string, []byte) ([]byte, error) {
		return nil, wantErr
	}, nil)
	if err != wantErr {
		t.Fatalf("expected operation error %v, got %v", wantErr, err)
	}
}
