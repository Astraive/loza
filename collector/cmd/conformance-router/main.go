package main

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"

	httpserver "github.com/astraive/loza/collector/server/http"
)

type recordedRequest struct {
	Method          string `json:"method"`
	Path            string `json:"path"`
	RawQuery        string `json:"raw_query"`
	ContentType     string `json:"content_type"`
	ContentEncoding string `json:"content_encoding"`
	Status          int    `json:"status"`
	Collector       string `json:"collector"`
	RouteMode       string `json:"route_mode"`
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

type conformanceState struct {
	mu           sync.Mutex
	requests     []recordedRequest
	failNextCode int
	currentMeta  map[*http.Request][2]string
}

func newConformanceState() *conformanceState {
	return &conformanceState{
		currentMeta: make(map[*http.Request][2]string),
	}
}

func (s *conformanceState) setMeta(r *http.Request, collector, mode string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.currentMeta[r] = [2]string{collector, mode}
}

func (s *conformanceState) popMeta(r *http.Request) (string, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	meta, ok := s.currentMeta[r]
	if ok {
		delete(s.currentMeta, r)
		return meta[0], meta[1]
	}
	return "", "public"
}

func (s *conformanceState) record(rec recordedRequest) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, rec)
}

func (s *conformanceState) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = nil
	s.failNextCode = 0
}

func (s *conformanceState) snapshot() []recordedRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]recordedRequest, len(s.requests))
	copy(out, s.requests)
	return out
}

func (s *conformanceState) setFailNext(code int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failNextCode = code
}

func (s *conformanceState) consumeFailNext() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	code := s.failNextCode
	s.failNextCode = 0
	return code
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func readBody(r *http.Request) ([]byte, error) {
	var reader io.Reader = r.Body
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Content-Encoding")), "gzip") {
		gz, err := gzip.NewReader(r.Body)
		if err != nil {
			return nil, err
		}
		defer func() { _ = gz.Close() }()
		reader = gz
	}
	return io.ReadAll(io.LimitReader(reader, 10<<20))
}

type conformanceHandlers struct{}

func (conformanceHandlers) HandleIngest(w http.ResponseWriter, r *http.Request) {
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	if !strings.HasPrefix(ct, "application/json") {
		writeJSON(w, http.StatusUnsupportedMediaType, map[string]string{
			"error": "expected application/json content-type, got: " + ct,
		})
		return
	}
	raw, err := readBody(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body_read_error: " + err.Error()})
		return
	}
	var env struct {
		APIVersion string           `json:"api_version"`
		Source     map[string]any   `json:"source"`
		Events     []map[string]any `json:"events"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json: " + err.Error()})
		return
	}
	if env.APIVersion != "v1" || len(env.Events) == 0 || env.Source == nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "expected canonical ingest envelope with api_version=v1, source, and non-empty events",
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"accepted": len(env.Events),
		"rejected": 0,
		"invalid":  0,
	})
}

func (conformanceHandlers) HandleValidate(w http.ResponseWriter, r *http.Request) {
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	if !strings.HasPrefix(ct, "application/json") {
		writeJSON(w, http.StatusUnsupportedMediaType, map[string]string{"error": "expected application/json"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"valid": true})
}

func (conformanceHandlers) HandleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}

func (conformanceHandlers) HandleReady(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ready"})
}

func (conformanceHandlers) HandleVersion(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"version":            "1.0.0",
		"ingest_api_version": "v1",
		"schema_version":     "v1",
		"event_version":      "v1",
	})
}

func (conformanceHandlers) HandleStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}

func (conformanceHandlers) HandleSinks(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"sinks": []any{}})
}

func (conformanceHandlers) HandleSink(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"name": r.PathValue("name")})
}

func (conformanceHandlers) HandleSinkTest(w http.ResponseWriter, r *http.Request) {
	if strings.TrimSpace(r.PathValue("name")) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing_sink_name"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "healthy"})
}

func (conformanceHandlers) HandleSchemaList(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"schemas": []any{}})
}

func (conformanceHandlers) HandleSchemaFields(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"fields": []any{}})
}

func (conformanceHandlers) HandleSchemaDiff(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"diff": []any{}})
}

func (conformanceHandlers) HandleSchemaCheck(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"valid": true})
}

func (conformanceHandlers) HandleSchemaPublish(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"published": true})
}

func (conformanceHandlers) HandleBlueprintPublish(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"published": true})
}

func (conformanceHandlers) HandleBlueprintList(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"blueprints": []any{}})
}

func (conformanceHandlers) HandleQuery(w http.ResponseWriter, r *http.Request) {
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	if !strings.HasPrefix(ct, "application/json") {
		writeJSON(w, http.StatusUnsupportedMediaType, map[string]string{"error": "expected application/json"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"rows": []any{}})
}

func (conformanceHandlers) HandleLQLQuery(w http.ResponseWriter, r *http.Request) {
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	if !strings.HasPrefix(ct, "application/json") {
		writeJSON(w, http.StatusUnsupportedMediaType, map[string]string{"error": "expected application/json"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"columns":  []any{},
		"rows":     []any{},
		"events":   []any{},
		"total":    0,
		"limit":    100,
		"has_more": false,
	})
}

func (conformanceHandlers) HandlePIIAudit(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"findings": []any{}})
}

func (conformanceHandlers) HandlePolicyValidate(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"valid": true, "errors": []any{}})
}

func (conformanceHandlers) HandleRetentionApply(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"applied": true})
}

func (conformanceHandlers) HandleKeyCreate(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusCreated, map[string]any{"id": "key_1"})
}

func (conformanceHandlers) HandleKeyRevoke(w http.ResponseWriter, r *http.Request) {
	if strings.TrimSpace(r.PathValue("id")) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing_key_id"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"revoked": true})
}

func (conformanceHandlers) HandleKeyRotate(w http.ResponseWriter, r *http.Request) {
	if strings.TrimSpace(r.PathValue("id")) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing_key_id"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"rotated": true})
}

func (conformanceHandlers) HandleDeleteEvents(w http.ResponseWriter, r *http.Request) {
	if strings.TrimSpace(r.PathValue("event_id")) == "" &&
		strings.TrimSpace(r.PathValue("tenant_id")) == "" &&
		strings.TrimSpace(r.PathValue("user_id")) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_path"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": 1})
}

func (conformanceHandlers) HandleDLQList(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"events": []any{}})
}

func (conformanceHandlers) HandleDLQReplayAll(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"replayed": 2})
}

func (conformanceHandlers) HandleDLQShow(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing_dlq_id"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id})
}

func (conformanceHandlers) HandleDLQReplay(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing_dlq_id"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"replayed": 1, "id": id})
}

func (conformanceHandlers) HandleDLQDelete(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("id"))
	if id == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing_dlq_id"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "id": id})
}

func (conformanceHandlers) HandleTail(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"events": []any{}})
}

func (conformanceHandlers) HandleWebSocketTicket(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"ticket": "tkt_1"})
}

func (conformanceHandlers) HandleReplay(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusAccepted, map[string]any{"replayed": 1})
}

func (conformanceHandlers) HandleOTLPLogs(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (conformanceHandlers) HandleOTLPTraces(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (conformanceHandlers) HandleOTLPMetrics(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (conformanceHandlers) HandleDatabaseConnections(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"connections": []any{}})
}

func (conformanceHandlers) HandleDatabaseConnectionTest(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (conformanceHandlers) HandleDatabaseQuery(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"rows": []any{}})
}

func (conformanceHandlers) HandleErrorGroupsTriageList(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"groups": []any{}})
}

func (conformanceHandlers) HandleErrorGroupTriageUpsert(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func main() {
	state := newConformanceState()
	collectorProtect := func(next http.Handler, _ string, resolve httpserver.CollectorResolver, mode httpserver.CollectorRouteMode) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			collector, _ := resolve(r)
			modeStr := "canonical"
			if mode == httpserver.LegacyCollectorRoute {
				modeStr = "legacy"
			}
			state.setMeta(r, collector, modeStr)
			next.ServeHTTP(w, r)
		})
	}

	mux := httpserver.BuildMux(
		"/events",
		"/health",
		"/ready",
		"/metrics",
		false,
		nil,
		nil,
		conformanceHandlers{},
		nil,
		collectorProtect,
		"default",
	)

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/__conformance/requests":
			writeJSON(w, http.StatusOK, state.snapshot())
			return
		case r.Method == http.MethodPost && r.URL.Path == "/__conformance/reset":
			state.reset()
			writeJSON(w, http.StatusOK, map[string]any{"reset": true})
			return
		case r.Method == http.MethodPost && r.URL.Path == "/__conformance/fail-next":
			code := http.StatusInternalServerError
			if raw := r.URL.Query().Get("status"); raw != "" {
				if parsed, err := strconv.Atoi(raw); err == nil && parsed >= 400 && parsed < 600 {
					code = parsed
				}
			}
			state.setFailNext(code)
			writeJSON(w, http.StatusOK, map[string]any{"fail_next": code})
			return
		}

		if failCode := state.consumeFailNext(); failCode != 0 {
			writeJSON(w, failCode, map[string]string{"error": "injected_error"})
			state.record(recordedRequest{
				Method:          r.Method,
				Path:            r.URL.Path,
				RawQuery:        r.URL.RawQuery,
				ContentType:     r.Header.Get("Content-Type"),
				ContentEncoding: r.Header.Get("Content-Encoding"),
				Status:          failCode,
				Collector:       "",
				RouteMode:       "injected",
			})
			return
		}

		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		mux.ServeHTTP(rec, r)
		collector, mode := state.popMeta(r)
		state.record(recordedRequest{
			Method:          r.Method,
			Path:            r.URL.Path,
			RawQuery:        r.URL.RawQuery,
			ContentType:     r.Header.Get("Content-Type"),
			ContentEncoding: r.Header.Get("Content-Encoding"),
			Status:          rec.status,
			Collector:       collector,
			RouteMode:       mode,
		})
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintf(os.Stderr, "listen failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("READY http://%s\n", ln.Addr().String())
	_ = os.Stdout.Sync()
	if err := http.Serve(ln, handler); err != nil {
		fmt.Fprintf(os.Stderr, "serve failed: %v\n", err)
		os.Exit(1)
	}
}
