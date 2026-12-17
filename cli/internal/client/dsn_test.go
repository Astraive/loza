package client

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestParseDSNLoopbackDefaults(t *testing.T) {
	tests := []struct {
		dsn      string
		endpoint string
	}{
		{"loza://localhost/audit", "http://localhost:9308"},
		{"loza://127.0.0.1/audit", "http://127.0.0.1:9308"},
		{"loza://[::1]/audit", "http://[::1]:9308"},
	}
	for _, tt := range tests {
		parts, err := ParseDSN(tt.dsn)
		if err != nil {
			t.Fatalf("ParseDSN(%q): %v", tt.dsn, err)
		}
		if parts.Endpoint != tt.endpoint {
			t.Errorf("ParseDSN(%q).Endpoint = %q, want %q", tt.dsn, parts.Endpoint, tt.endpoint)
		}
		if parts.Collector != "audit" {
			t.Errorf("ParseDSN(%q).Collector = %q, want audit", tt.dsn, parts.Collector)
		}
		if parts.Env != "default" {
			t.Errorf("ParseDSN(%q).Env = %q, want default", tt.dsn, parts.Env)
		}
	}
}

func TestParseDSNRemoteTLSAndParams(t *testing.T) {
	parts, err := ParseDSN("loza://user:secret@collector.example.com/orders?env=prod&service=checkout")
	if err != nil {
		t.Fatalf("ParseDSN: %v", err)
	}
	if parts.Endpoint != "https://collector.example.com:443" {
		t.Errorf("Endpoint = %q, want https://collector.example.com:443", parts.Endpoint)
	}
	if parts.Collector != "orders" || parts.Env != "prod" || parts.Service != "checkout" {
		t.Errorf("unexpected scope: %+v", parts)
	}
	if parts.Username != "user" || parts.Password != "secret" {
		t.Errorf("unexpected credentials: user=%q pass=%q", parts.Username, parts.Password)
	}

	pubParts, err := ParseDSN("loza://lz_pub_abc@collector.example.com:8443/orders")
	if err != nil {
		t.Fatalf("ParseDSN lz_pub_: %v", err)
	}
	if pubParts.Endpoint != "https://collector.example.com:8443" || pubParts.Username != "lz_pub_abc" || pubParts.Password != "" {
		t.Errorf("unexpected lz_pub_ parts: %+v", pubParts)
	}

	noTLS, err := ParseDSN("loza://collector.example.com/orders?tls=false")
	if err != nil {
		t.Fatalf("ParseDSN tls=false: %v", err)
	}
	if noTLS.Endpoint != "http://collector.example.com:80" {
		t.Errorf("Endpoint = %q, want http://collector.example.com:80", noTLS.Endpoint)
	}
}

func TestParseDSNRejectsInvalidInputs(t *testing.T) {
	invalid := []string{
		"",
		"http://localhost:9308/default",
		"loza://localhost",
		"loza://localhost/",
		"loza://localhost/a/b",
		"loza://user@collector.example.com/orders",
	}
	for _, raw := range invalid {
		if _, err := ParseDSN(raw); err == nil {
			t.Errorf("ParseDSN(%q) succeeded, want error", raw)
		}
	}
}

func TestResolveConnectionPrecedenceAndTLSGuard(t *testing.T) {
	conn, err := ResolveConnection(ConnectionConfig{
		DSN:              "loza://localhost:9308/from-dsn?env=staging&service=dsn-svc",
		Collector:        "from-flag",
		Env:              "prod",
		DefaultEndpoint:  "http://127.0.0.1:9999",
		DefaultCollector: "default",
		DefaultEnv:       "default",
		DefaultService:   "default-svc",
	})
	if err != nil {
		t.Fatalf("ResolveConnection: %v", err)
	}
	if conn.Endpoint != "http://localhost:9308" {
		t.Errorf("Endpoint = %q, want http://localhost:9308", conn.Endpoint)
	}
	if conn.Collector != "from-flag" {
		t.Errorf("Collector = %q, want from-flag (flag overrides DSN)", conn.Collector)
	}
	if conn.Env != "prod" {
		t.Errorf("Env = %q, want prod (flag overrides DSN)", conn.Env)
	}
	if conn.Service != "dsn-svc" {
		t.Errorf("Service = %q, want dsn-svc (DSN overrides default)", conn.Service)
	}

	// Non-loopback plaintext HTTP with credentials must be rejected.
	_, err = ResolveConnection(ConnectionConfig{
		DSN: "loza://user:pass@collector.example.com/orders?tls=false",
	})
	if err == nil || !strings.Contains(err.Error(), "TLS") {
		t.Fatalf("expected TLS error for non-local plaintext credentials, got %v", err)
	}

	_, err = ResolveConnection(ConnectionConfig{
		Endpoint:  "http://collector.example.com:9308",
		Collector: "orders",
		APIKey:    "lz_sec_test",
	})
	if err == nil || !strings.Contains(err.Error(), "TLS") {
		t.Fatalf("expected TLS error for non-local plaintext API key, got %v", err)
	}
}

func TestQueryLQLWithConnectionMatchesLQL051Contract(t *testing.T) {
	resetAllowedOrigins(t)
	var gotPath, gotEnv, gotService, gotAuth string
	var gotPayload map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotEnv = r.Header.Get("X-Loza-Env")
		gotService = r.Header.Get("X-Loza-Service")
		gotAuth = r.Header.Get("Authorization")
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &gotPayload)
		_, _ = w.Write([]byte(`{"columns":["event_id"],"rows":[]}`))
	}))
	defer srv.Close()
	SetAllowedOrigins(srv.URL)

	conn := ResolvedConnection{
		Endpoint:           srv.URL,
		Collector:          "orders",
		APIKey:             "lz_sec_key",
		Env:                "production",
		Service:            "checkout",
		DatabaseConnection: "analytics",
	}
	_, err := QueryLQLWithConnection(context.Background(), conn, "from events | limit 5", map[string]any{"service": "checkout"}, 5)
	if err != nil {
		t.Fatalf("QueryLQLWithConnection: %v", err)
	}
	if gotPath != "/collectors/orders/lql/query" {
		t.Fatalf("path = %q, want /collectors/orders/lql/query", gotPath)
	}
	if gotEnv != "production" {
		t.Errorf("X-Loza-Env = %q, want production", gotEnv)
	}
	if gotService != "checkout" {
		t.Errorf("X-Loza-Service = %q, want checkout", gotService)
	}
	if gotAuth != "Bearer lz_sec_key" {
		t.Errorf("Authorization = %q, want Bearer lz_sec_key", gotAuth)
	}
	if gotPayload["connection"] != "analytics" {
		t.Errorf("payload connection = %#v, want analytics", gotPayload["connection"])
	}
	if gotPayload["query"] != "from events | limit 5" {
		t.Errorf("payload query = %#v", gotPayload["query"])
	}
}
