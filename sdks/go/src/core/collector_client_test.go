package core

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestNewCollectorClientDefaultTimeout(t *testing.T) {
	client := NewCollectorClient(CollectorClientConfig{
		Endpoint: "http://127.0.0.1:9308",
	})
	if client.client == nil {
		t.Fatal("expected non-nil default http.Client")
	}
	if client.client.Timeout <= 0 {
		t.Fatalf("expected non-zero default HTTP timeout, got %v", client.client.Timeout)
	}
	if client.client.Timeout != defaultCollectorClientTimeout {
		t.Fatalf("expected default HTTP timeout %v, got %v", defaultCollectorClientTimeout, client.client.Timeout)
	}

	custom := &http.Client{Timeout: 7 * time.Second}
	withCustom := NewCollectorClient(CollectorClientConfig{
		Endpoint: "http://127.0.0.1:9308",
		Client:   custom,
	})
	if withCustom.client != custom {
		t.Fatal("expected custom http.Client to be preserved")
	}
}

func TestCollectorClientTailUsesGETAndQueryParams(t *testing.T) {
	type capturedRequest struct {
		method string
		path   string
		query  string
		auth   string
		body   string
	}
	var got capturedRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawBody, _ := io.ReadAll(r.Body)
		got = capturedRequest{
			method: r.Method,
			path:   r.URL.Path,
			query:  r.URL.RawQuery,
			auth:   r.Header.Get("Authorization"),
			body:   string(rawBody),
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"events":[]}`))
	}))
	defer srv.Close()

	client := NewCollectorClient(CollectorClientConfig{
		Endpoint: srv.URL,
		APIKey:   "secret-key",
		Insecure: true,
		Client:   srv.Client(),
	})

	filter := json.RawMessage(`{"service":"payments","kind":"event","limit":50,"since":"2026-01-01T00:00:00Z","trace_id":"tr_123"}`)
	if _, err := client.Tail(context.Background(), filter); err != nil {
		t.Fatalf("Tail returned error: %v", err)
	}
	if got.method != http.MethodGet {
		t.Fatalf("expected GET /tail, got %s", got.method)
	}
	if got.path != "/tail" {
		t.Fatalf("expected path /tail, got %s", got.path)
	}
	if got.auth != "Bearer secret-key" {
		t.Fatalf("expected Authorization Bearer header, got %q", got.auth)
	}
	if got.body != "" {
		t.Fatalf("expected empty request body for GET /tail, got %q", got.body)
	}
	const wantQuery = "kind=event&limit=50&service=payments&since=2026-01-01T00%3A00%3A00Z&trace_id=tr_123"
	if got.query != wantQuery {
		t.Fatalf("expected query %q, got %q", wantQuery, got.query)
	}

	// Empty and nil filters should call GET /tail with no query string.
	for _, empty := range []json.RawMessage{nil, json.RawMessage(``), json.RawMessage(`null`), json.RawMessage(`{}`)} {
		if _, err := client.Tail(context.Background(), empty); err != nil {
			t.Fatalf("Tail(%q) returned error: %v", string(empty), err)
		}
		if got.method != http.MethodGet || got.path != "/tail" || got.query != "" {
			t.Fatalf("expected GET /tail without query for %q, got %s %s?%s", string(empty), got.method, got.path, got.query)
		}
	}

	// Scoped collector path should be preserved.
	scoped := NewCollectorClient(CollectorClientConfig{
		Endpoint:      srv.URL,
		CollectorName: "prod-west",
		APIKey:        "secret-key",
		Insecure:      true,
		Client:        srv.Client(),
	})
	if _, err := scoped.Tail(context.Background(), json.RawMessage(`{"service":"checkout"}`)); err != nil {
		t.Fatalf("scoped Tail returned error: %v", err)
	}
	if got.method != http.MethodGet || got.path != "/collectors/prod-west/tail" || got.query != "service=checkout" {
		t.Fatalf("unexpected scoped tail request: %s %s?%s", got.method, got.path, got.query)
	}
}

func TestCollectorClientDLQListUsesGETAndQueryParams(t *testing.T) {
	var hits int
	var gotMethod, gotPath, gotQuery, gotAuth, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		rawBody, _ := io.ReadAll(r.Body)
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		gotAuth = r.Header.Get("Authorization")
		gotBody = string(rawBody)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"events":[],"count":0}`))
	}))
	defer srv.Close()

	client := NewCollectorClient(CollectorClientConfig{
		Endpoint: srv.URL,
		APIKey:   "dlq-key",
		Insecure: true,
		Client:   srv.Client(),
	})

	if _, err := client.DLQList(context.Background(), json.RawMessage(`{"limit":25,"service":"billing"}`)); err != nil {
		t.Fatalf("DLQList returned error: %v", err)
	}
	if gotMethod != http.MethodGet {
		t.Fatalf("expected GET /dlq, got %s", gotMethod)
	}
	if gotPath != "/dlq" {
		t.Fatalf("expected path /dlq, got %s", gotPath)
	}
	if gotQuery != "limit=25&service=billing" {
		t.Fatalf("expected query limit=25&service=billing, got %q", gotQuery)
	}
	if gotAuth != "Bearer dlq-key" {
		t.Fatalf("expected Authorization Bearer header, got %q", gotAuth)
	}
	if gotBody != "" {
		t.Fatalf("expected empty request body for GET /dlq, got %q", gotBody)
	}

	if _, err := client.DLQList(context.Background(), nil); err != nil {
		t.Fatalf("DLQList(nil) returned error: %v", err)
	}
	if gotMethod != http.MethodGet || gotPath != "/dlq" || gotQuery != "" {
		t.Fatalf("expected GET /dlq without query, got %s %s?%s", gotMethod, gotPath, gotQuery)
	}

	// Malformed filter should fail before issuing any HTTP request.
	beforeHits := hits
	if _, err := client.DLQList(context.Background(), json.RawMessage(`not-json`)); err == nil {
		t.Fatal("expected error for malformed JSON filter")
	}
	if hits != beforeHits {
		t.Fatalf("expected no HTTP request for malformed filter, got %d new hits", hits-beforeHits)
	}
}

func TestCollectorClientReplayAndDLQUseCollectorPath(t *testing.T) {
	var gotMethod, gotPath, gotQuery, gotEnv string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		gotEnv = r.Header.Get("X-Loza-Env")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	scoped := NewCollectorClient(CollectorClientConfig{
		Endpoint:      srv.URL,
		CollectorName: "prod-west",
		Environment:   "prod",
		APIKey:        "scoped-key",
		Insecure:      true,
		Client:        srv.Client(),
	})

	if _, err := scoped.Replay(context.Background(), json.RawMessage(`{"events":[]}`)); err != nil {
		t.Fatalf("scoped Replay returned error: %v", err)
	}
	if gotMethod != http.MethodPost || gotPath != "/collectors/prod-west/replay" || gotEnv != "prod" {
		t.Fatalf("unexpected scoped Replay request: %s %s (env=%q)", gotMethod, gotPath, gotEnv)
	}

	if _, err := scoped.DLQList(context.Background(), json.RawMessage(`{"limit":10}`)); err != nil {
		t.Fatalf("scoped DLQList returned error: %v", err)
	}
	if gotMethod != http.MethodGet || gotPath != "/collectors/prod-west/dlq" || gotQuery != "limit=10" {
		t.Fatalf("unexpected scoped DLQList request: %s %s?%s", gotMethod, gotPath, gotQuery)
	}

	if _, err := scoped.DLQRead(context.Background(), "dlq_1"); err != nil {
		t.Fatalf("scoped DLQRead returned error: %v", err)
	}
	if gotMethod != http.MethodGet || gotPath != "/collectors/prod-west/dlq/dlq_1" {
		t.Fatalf("unexpected scoped DLQRead request: %s %s", gotMethod, gotPath)
	}

	if _, err := scoped.DLQReplay(context.Background(), "dlq_1"); err != nil {
		t.Fatalf("scoped DLQReplay returned error: %v", err)
	}
	if gotMethod != http.MethodPost || gotPath != "/collectors/prod-west/dlq/dlq_1/replay" {
		t.Fatalf("unexpected scoped DLQReplay request: %s %s", gotMethod, gotPath)
	}

	// Unscoped client retains legacy paths when CollectorName is empty.
	unscoped := NewCollectorClient(CollectorClientConfig{
		Endpoint: srv.URL,
		APIKey:   "legacy-key",
		Insecure: true,
		Client:   srv.Client(),
	})
	if _, err := unscoped.Replay(context.Background(), json.RawMessage(`{"events":[]}`)); err != nil {
		t.Fatalf("unscoped Replay returned error: %v", err)
	}
	if gotMethod != http.MethodPost || gotPath != "/replay" {
		t.Fatalf("unexpected unscoped Replay request: %s %s", gotMethod, gotPath)
	}
	if _, err := unscoped.DLQRead(context.Background(), "dlq_1"); err != nil {
		t.Fatalf("unscoped DLQRead returned error: %v", err)
	}
	if gotMethod != http.MethodGet || gotPath != "/dlq/dlq_1" {
		t.Fatalf("unexpected unscoped DLQRead request: %s %s", gotMethod, gotPath)
	}
	if _, err := unscoped.DLQReplay(context.Background(), "dlq_1"); err != nil {
		t.Fatalf("unscoped DLQReplay returned error: %v", err)
	}
	if gotMethod != http.MethodPost || gotPath != "/dlq/dlq_1/replay" {
		t.Fatalf("unexpected unscoped DLQReplay request: %s %s", gotMethod, gotPath)
	}
}
