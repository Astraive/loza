package httpserver

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
)

type routeTestHandlers struct {
	scope AuthorizedCollector
	seen  bool
}

func (h *routeTestHandlers) handle(w http.ResponseWriter, r *http.Request) {
	h.scope, h.seen = AuthorizedCollectorFromContext(r.Context())
	w.WriteHeader(http.StatusOK)
}

func (h *routeTestHandlers) HandleIngest(w http.ResponseWriter, r *http.Request)      { h.handle(w, r) }
func (h *routeTestHandlers) HandleOTLPLogs(w http.ResponseWriter, r *http.Request)    { h.handle(w, r) }
func (h *routeTestHandlers) HandleOTLPTraces(w http.ResponseWriter, r *http.Request)  { h.handle(w, r) }
func (h *routeTestHandlers) HandleOTLPMetrics(w http.ResponseWriter, r *http.Request) { h.handle(w, r) }
func (h *routeTestHandlers) HandleHealth(w http.ResponseWriter, r *http.Request)      { h.handle(w, r) }
func (h *routeTestHandlers) HandleReady(w http.ResponseWriter, r *http.Request)       { h.handle(w, r) }
func (h *routeTestHandlers) HandleVersion(w http.ResponseWriter, r *http.Request)     { h.handle(w, r) }
func (h *routeTestHandlers) HandleStatus(w http.ResponseWriter, r *http.Request)      { h.handle(w, r) }
func (h *routeTestHandlers) HandleValidate(w http.ResponseWriter, r *http.Request)    { h.handle(w, r) }
func (h *routeTestHandlers) HandleSinks(w http.ResponseWriter, r *http.Request)       { h.handle(w, r) }
func (h *routeTestHandlers) HandleSink(w http.ResponseWriter, r *http.Request)        { h.handle(w, r) }
func (h *routeTestHandlers) HandleSinkTest(w http.ResponseWriter, r *http.Request)    { h.handle(w, r) }
func (h *routeTestHandlers) HandleSchemaList(w http.ResponseWriter, r *http.Request)  { h.handle(w, r) }
func (h *routeTestHandlers) HandleSchemaFields(w http.ResponseWriter, r *http.Request) {
	h.handle(w, r)
}
func (h *routeTestHandlers) HandleSchemaDiff(w http.ResponseWriter, r *http.Request)  { h.handle(w, r) }
func (h *routeTestHandlers) HandleSchemaCheck(w http.ResponseWriter, r *http.Request) { h.handle(w, r) }
func (h *routeTestHandlers) HandleSchemaPublish(w http.ResponseWriter, r *http.Request) {
	h.handle(w, r)
}
func (h *routeTestHandlers) HandleBlueprintPublish(w http.ResponseWriter, r *http.Request) {
	h.handle(w, r)
}
func (h *routeTestHandlers) HandleBlueprintList(w http.ResponseWriter, r *http.Request) {
	h.handle(w, r)
}
func (h *routeTestHandlers) HandleQuery(w http.ResponseWriter, r *http.Request)    { h.handle(w, r) }
func (h *routeTestHandlers) HandleLQLQuery(w http.ResponseWriter, r *http.Request) { h.handle(w, r) }
func (h *routeTestHandlers) HandlePIIAudit(w http.ResponseWriter, r *http.Request) { h.handle(w, r) }
func (h *routeTestHandlers) HandlePolicyValidate(w http.ResponseWriter, r *http.Request) {
	h.handle(w, r)
}
func (h *routeTestHandlers) HandleRetentionApply(w http.ResponseWriter, r *http.Request) {
	h.handle(w, r)
}
func (h *routeTestHandlers) HandleKeyCreate(w http.ResponseWriter, r *http.Request) { h.handle(w, r) }
func (h *routeTestHandlers) HandleKeyRevoke(w http.ResponseWriter, r *http.Request) { h.handle(w, r) }
func (h *routeTestHandlers) HandleKeyRotate(w http.ResponseWriter, r *http.Request) { h.handle(w, r) }
func (h *routeTestHandlers) HandleDeleteEvents(w http.ResponseWriter, r *http.Request) {
	h.handle(w, r)
}
func (h *routeTestHandlers) HandleDLQList(w http.ResponseWriter, r *http.Request) { h.handle(w, r) }
func (h *routeTestHandlers) HandleDLQReplayAll(w http.ResponseWriter, r *http.Request) {
	h.handle(w, r)
}
func (h *routeTestHandlers) HandleDLQShow(w http.ResponseWriter, r *http.Request)   { h.handle(w, r) }
func (h *routeTestHandlers) HandleDLQReplay(w http.ResponseWriter, r *http.Request) { h.handle(w, r) }
func (h *routeTestHandlers) HandleDLQDelete(w http.ResponseWriter, r *http.Request) { h.handle(w, r) }
func (h *routeTestHandlers) HandleTail(w http.ResponseWriter, r *http.Request)      { h.handle(w, r) }
func (h *routeTestHandlers) HandleWebSocketTicket(w http.ResponseWriter, r *http.Request) {
	h.handle(w, r)
}
func (h *routeTestHandlers) HandleDatabaseConnections(w http.ResponseWriter, r *http.Request) {
	h.handle(w, r)
}
func (h *routeTestHandlers) HandleDatabaseConnectionTest(w http.ResponseWriter, r *http.Request) {
	h.handle(w, r)
}
func (h *routeTestHandlers) HandleDatabaseQuery(w http.ResponseWriter, r *http.Request) {
	h.handle(w, r)
}
func (h *routeTestHandlers) HandleReplay(w http.ResponseWriter, r *http.Request) { h.handle(w, r) }
func (h *routeTestHandlers) HandleErrorGroupsTriageList(w http.ResponseWriter, r *http.Request) {
	h.handle(w, r)
}
func (h *routeTestHandlers) HandleErrorGroupTriageUpsert(w http.ResponseWriter, r *http.Request) {
	h.handle(w, r)
}

func TestBuildMuxCollectorScopedAuthorization(t *testing.T) {
	handlers := &routeTestHandlers{}
	protect := func(next http.Handler, _ string) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer test" {
				http.Error(w, "Unauthorized", http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
	collectorProtect := func(next http.Handler, _ string, resolve CollectorResolver, mode CollectorRouteMode) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if mode == CanonicalCollectorRoute && r.Header.Get("Authorization") != "Bearer test" {
				http.Error(w, "Unauthorized", http.StatusUnauthorized)
				return
			}
			collector, ok := resolve(r)
			if mode == CanonicalCollectorRoute && (!ok || collector != "orders" || r.Header.Get("X-Loza-Env") != "dev") {
				http.Error(w, "Forbidden", http.StatusForbidden)
				return
			}
			next.ServeHTTP(w, r.WithContext(WithAuthorizedCollector(r.Context(), collector, "dev")))
		})
	}
	mux := BuildMux("", "/health", "/ready", "/metrics", false, nil, nil, handlers, protect, collectorProtect, "")

	request := func(path string, headers map[string]string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, path, nil)
		for name, value := range headers {
			req.Header.Set(name, value)
		}
		response := httptest.NewRecorder()
		mux.ServeHTTP(response, req)
		return response
	}

	response := request("/collectors/orders/events", map[string]string{"Authorization": "Bearer test", "X-Loza-Env": "dev"})
	if response.Code != http.StatusOK {
		t.Fatalf("authorized scoped write status = %d, want %d", response.Code, http.StatusOK)
	}
	if !handlers.seen || handlers.scope.Name != "orders" || handlers.scope.Environment != "dev" {
		t.Fatalf("handler scope = %#v (seen %t), want authorized orders/dev", handlers.scope, handlers.seen)
	}
	if response = request("/collectors/payments/events", map[string]string{"Authorization": "Bearer test", "X-Loza-Env": "dev"}); response.Code != http.StatusForbidden {
		t.Fatalf("wrong collector status = %d, want %d", response.Code, http.StatusForbidden)
	}
	if response = request("/collectors/orders/events", map[string]string{"Authorization": "Bearer test", "X-Loza-Env": "prod"}); response.Code != http.StatusForbidden {
		t.Fatalf("wrong environment status = %d, want %d", response.Code, http.StatusForbidden)
	}
	if response = request("/collectors/orders/events", nil); response.Code != http.StatusUnauthorized {
		t.Fatalf("missing canonical credentials status = %d, want %d", response.Code, http.StatusUnauthorized)
	}
	if response = request("/events", map[string]string{"Authorization": "Bearer test", "X-Loza-Env": "dev"}); response.Code != http.StatusNotFound {
		t.Fatalf("unscoped write without default status = %d, want %d", response.Code, http.StatusNotFound)
	}

	health := httptest.NewRecorder()
	mux.ServeHTTP(health, httptest.NewRequest(http.MethodGet, "/health", nil))
	if health.Code != http.StatusOK {
		t.Fatalf("public health status = %d, want %d", health.Code, http.StatusOK)
	}
}

func TestBuildMuxRoutesScopedWebSocketTail(t *testing.T) {
	handlers := &routeTestHandlers{}
	tail := http.HandlerFunc(handlers.handle)
	collectorProtect := func(next http.Handler, _ string, resolve CollectorResolver, mode CollectorRouteMode) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			collector, ok := resolve(r)
			if mode != CanonicalCollectorRoute || !ok {
				http.Error(w, "Forbidden", http.StatusForbidden)
				return
			}
			next.ServeHTTP(w, r.WithContext(WithAuthorizedCollector(r.Context(), collector, "prod")))
		})
	}
	mux := BuildMux("", "/health", "/ready", "/metrics", false, nil, tail, handlers, nil, collectorProtect, "")

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/collectors/orders/ws/tail", nil))

	if response.Code != http.StatusOK {
		t.Fatalf("scoped websocket tail status = %d, want %d", response.Code, http.StatusOK)
	}
	if !handlers.seen || handlers.scope.Name != "orders" || handlers.scope.Environment != "prod" {
		t.Fatalf("handler scope = %#v (seen %t), want authorized orders/prod", handlers.scope, handlers.seen)
	}
}

func TestBuildMuxMetricsPathCollisionDoesNotPanic(t *testing.T) {
	metricsHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	})
	for _, reserved := range []string{"/health", "/healthz", "/ready", "/readyz", "/version", "/status"} {
		t.Run(reserved, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("BuildMux panicked with metricsPath=%q: %v", reserved, r)
				}
			}()
			_ = BuildMux("", "/health", "/ready", reserved, true, metricsHandler, nil, &routeTestHandlers{}, nil, nil, "default")
		})
	}
}

func TestBuildMuxRegistersCustomMetricsPath(t *testing.T) {
	metricsHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	})
	mux := BuildMux("", "/health", "/ready", "/custom-metrics", true, metricsHandler, nil, &routeTestHandlers{}, nil, nil, "")

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/custom-metrics", nil))
	if rec.Code != http.StatusTeapot {
		t.Fatalf("custom metrics status = %d, want %d", rec.Code, http.StatusTeapot)
	}
}

func TestBuildMuxUsesLogWriteScopeForCanonicalOTLPLogs(t *testing.T) {
	handlers := &routeTestHandlers{}
	var requiredPermission string
	collectorProtect := func(next http.Handler, permission string, _ CollectorResolver, _ CollectorRouteMode) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requiredPermission = permission
			next.ServeHTTP(w, r)
		})
	}
	mux := BuildMux("", "/health", "/ready", "/metrics", false, nil, nil, handlers, nil, collectorProtect, "")

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/collectors/logs/otlp/logs", nil))
	if requiredPermission != "logs:write" {
		t.Fatalf("canonical OTLP log permission = %q, want logs:write", requiredPermission)
	}
	if response.Code != http.StatusOK {
		t.Fatalf("canonical OTLP log status = %d, want 200", response.Code)
	}
}

func TestBuildMuxUnifiedOTLPRoutesAndPermissions(t *testing.T) {
	tests := []struct {
		name           string
		path           string
		wantPermission string
		wantCollector  string
	}{
		{name: "root logs", path: "/v1/logs", wantPermission: "logs:write", wantCollector: "default"},
		{name: "root traces", path: "/v1/traces", wantPermission: "traces:write", wantCollector: "default"},
		{name: "root metrics", path: "/v1/metrics", wantPermission: "metrics:write", wantCollector: "default"},
		{name: "legacy root logs", path: "/otlp/logs", wantPermission: "logs:write", wantCollector: "default"},
		{name: "scoped logs", path: "/collectors/payments/v1/logs", wantPermission: "logs:write", wantCollector: "payments"},
		{name: "scoped traces", path: "/collectors/payments/v1/traces", wantPermission: "traces:write", wantCollector: "payments"},
		{name: "scoped metrics", path: "/collectors/payments/v1/metrics", wantPermission: "metrics:write", wantCollector: "payments"},
		{name: "scoped legacy logs", path: "/collectors/payments/otlp/logs", wantPermission: "logs:write", wantCollector: "payments"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			handlers := &routeTestHandlers{}
			var gotRoutePerm, gotCollectorPerm string
			protect := func(next http.Handler, perm string) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					gotRoutePerm = perm
					next.ServeHTTP(w, r)
				})
			}
			collectorProtect := func(next http.Handler, perm string, resolve CollectorResolver, _ CollectorRouteMode) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					gotCollectorPerm = perm
					collector, ok := resolve(r)
					if !ok {
						http.Error(w, "Forbidden", http.StatusForbidden)
						return
					}
					next.ServeHTTP(w, r.WithContext(WithAuthorizedCollector(r.Context(), collector, "prod")))
				})
			}
			mux := BuildMux("", "/health", "/ready", "/metrics", false, nil, nil, handlers, protect, collectorProtect, "default")

			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, tc.path, nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("%s status = %d, want 200", tc.path, rec.Code)
			}
			if gotCollectorPerm != tc.wantPermission {
				t.Fatalf("%s collector permission = %q, want %q", tc.path, gotCollectorPerm, tc.wantPermission)
			}
			if tc.wantCollector == "default" && gotRoutePerm != tc.wantPermission {
				t.Fatalf("%s route permission = %q, want %q", tc.path, gotRoutePerm, tc.wantPermission)
			}
			if !handlers.seen || handlers.scope.Name != tc.wantCollector {
				t.Fatalf("%s resolved collector = %q (seen=%t), want %q", tc.path, handlers.scope.Name, handlers.seen, tc.wantCollector)
			}
		})
	}
}

// TestBuildMuxIngestPathCollisionDoesNotPanic reproduces the startup panic
// that occurred when the configured ingest path matched a built-in POST
// route. The guard used to exclude only /events and /ingest, so any other
// built-in POST pattern registered the same method+pattern twice and Go 1.22
// ServeMux panicked.
func TestBuildMuxIngestPathCollisionDoesNotPanic(t *testing.T) {
	collidingPaths := []string{
		"/events",
		"/ingest",
		"/events/batch",
		"/events/ndjson",
		"/validate",
		"/otlp/logs",
		"/query",
		"/keys",
		"/dlq/replay",
	}
	for _, defaultCollector := range []string{"", "default"} {
		for _, ingestPath := range collidingPaths {
			t.Run("default="+defaultCollector+"_ingest="+ingestPath, func(t *testing.T) {
				defer func() {
					if r := recover(); r != nil {
						t.Fatalf("BuildMux panicked for ingestPath %q (defaultCollector %q): %v", ingestPath, defaultCollector, r)
					}
				}()
				handlers := &routeTestHandlers{}
				_ = BuildMux(ingestPath, "/health", "/ready", "/metrics", false, nil, nil, handlers, nil, nil, defaultCollector)
			})
		}
	}
}

// TestBuildMuxCustomProbePathsCollisionDoesNotPanic covers the same duplicate
// registration class for the health, ready and metrics configurable paths,
// which previously relied on incomplete hardcoded exclusion lists as well.
func TestBuildMuxCustomProbePathsCollisionDoesNotPanic(t *testing.T) {
	metricsHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	cases := []struct {
		name    string
		health  string
		ready   string
		metrics string
		enabled bool
	}{
		{name: "health_equals_ready_builtin", health: "/ready"},
		{name: "ready_equals_health_builtin", ready: "/health"},
		{name: "health_equals_data_route", health: "/status"},
		{name: "ready_equals_version", ready: "/version"},
		{name: "metrics_equals_health", metrics: "/health", enabled: true},
		{name: "health_and_ready_same_custom_path", health: "/probe", ready: "/probe"},
	}
	for _, defaultCollector := range []string{"", "default"} {
		for _, tc := range cases {
			t.Run("default="+defaultCollector+"_"+tc.name, func(t *testing.T) {
				defer func() {
					if r := recover(); r != nil {
						t.Fatalf("BuildMux panicked for %s (defaultCollector %q): %v", tc.name, defaultCollector, r)
					}
				}()
				handlers := &routeTestHandlers{}
				_ = BuildMux("", tc.health, tc.ready, tc.metrics, tc.enabled, metricsHandler, nil, handlers, nil, nil, defaultCollector)
			})
		}
	}
}

// TestBuildMuxRegistersNonCollidingIngestPath verifies the custom ingest path
// is still registered when it does not collide with a built-in route.
func TestBuildMuxRegistersNonCollidingIngestPath(t *testing.T) {
	collectorProtect := func(next http.Handler, _ string, resolve CollectorResolver, _ CollectorRouteMode) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			collector, ok := resolve(r)
			if !ok {
				http.Error(w, "Forbidden", http.StatusForbidden)
				return
			}
			next.ServeHTTP(w, r.WithContext(WithAuthorizedCollector(r.Context(), collector, "dev")))
		})
	}

	handlers := &routeTestHandlers{}
	mux := BuildMux("/custom/ingest", "/health", "/ready", "/metrics", false, nil, nil, handlers, nil, collectorProtect, "")

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/collectors/orders/custom/ingest", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("custom canonical ingest status = %d, want %d", response.Code, http.StatusOK)
	}
	if !handlers.seen {
		t.Fatal("custom canonical ingest route did not reach the ingest handler")
	}

	handlers = &routeTestHandlers{}
	mux = BuildMux("/custom/ingest", "/health", "/ready", "/metrics", false, nil, nil, handlers, nil, collectorProtect, "default")
	response = httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/custom/ingest", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("custom legacy ingest status = %d, want %d", response.Code, http.StatusOK)
	}
	if !handlers.seen {
		t.Fatal("custom legacy ingest route did not reach the ingest handler")
	}
}

func TestBuildMuxRejectsCanonicalScopedSchemaAndBlueprintWrites(t *testing.T) {
	for _, tc := range []struct {
		name          string
		canonicalPath string
		legacyPath    string
	}{
		{
			name:          "schema_publish",
			canonicalPath: "/collectors/collector-a/schema/publish",
			legacyPath:    "/schema/publish",
		},
		{
			name:          "schema_blueprint",
			canonicalPath: "/collectors/collector-a/schema/blueprint",
			legacyPath:    "/schema/blueprint",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handlers := &routeTestHandlers{}
			var gotRoutePerm, gotCollectorPerm string
			protect := func(next http.Handler, perm string) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					gotRoutePerm = perm
					next.ServeHTTP(w, r)
				})
			}
			collectorProtect := func(next http.Handler, perm string, resolve CollectorResolver, _ CollectorRouteMode) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					gotCollectorPerm = perm
					collector, ok := resolve(r)
					if !ok {
						http.Error(w, "Forbidden", http.StatusForbidden)
						return
					}
					next.ServeHTTP(w, r.WithContext(WithAuthorizedCollector(r.Context(), collector, "prod")))
				})
			}

			mux := BuildMux("", "/health", "/ready", "/metrics", false, nil, nil, handlers, protect, collectorProtect, "default")

			canonicalRec := httptest.NewRecorder()
			mux.ServeHTTP(canonicalRec, httptest.NewRequest(http.MethodPost, tc.canonicalPath, nil))
			if canonicalRec.Code != http.StatusBadRequest {
				t.Fatalf("canonical %s status = %d, want %d (body=%s)", tc.canonicalPath, canonicalRec.Code, http.StatusBadRequest, canonicalRec.Body.String())
			}
			if gotCollectorPerm != "project:admin" {
				t.Fatalf("canonical %s collector permission = %q, want project:admin", tc.canonicalPath, gotCollectorPerm)
			}
			if handlers.seen {
				t.Fatalf("canonical %s unexpectedly invoked publish handler", tc.canonicalPath)
			}
			if canonicalRec.Body.String() != "{\"error\":\"scoped_operation_unsupported\"}\n" {
				t.Fatalf("canonical %s body = %q, want scoped_operation_unsupported", tc.canonicalPath, canonicalRec.Body.String())
			}

			legacyRec := httptest.NewRecorder()
			mux.ServeHTTP(legacyRec, httptest.NewRequest(http.MethodPost, tc.legacyPath, nil))
			if legacyRec.Code != http.StatusOK {
				t.Fatalf("legacy %s status = %d, want %d", tc.legacyPath, legacyRec.Code, http.StatusOK)
			}
			if gotRoutePerm != "schema:write" {
				t.Fatalf("legacy %s route permission = %q, want schema:write", tc.legacyPath, gotRoutePerm)
			}
			if !handlers.seen {
				t.Fatalf("legacy %s did not invoke publish handler", tc.legacyPath)
			}
		})
	}
}

func TestBuildMuxRejectsScopedPrincipalsOnGlobalLegacyRoutes(t *testing.T) {
	globalRoutes := []struct {
		method string
		path   string
	}{
		{method: http.MethodPost, path: "/sinks/stdout/test"},
		{method: http.MethodPost, path: "/schema/publish"},
		{method: http.MethodPost, path: "/schema/blueprint"},
		{method: http.MethodPost, path: "/replay"},
		{method: http.MethodPost, path: "/audit/pii"},
		{method: http.MethodPost, path: "/retention/apply"},
		{method: http.MethodGet, path: "/dlq"},
		{method: http.MethodPost, path: "/dlq/replay"},
		{method: http.MethodGet, path: "/dlq/rec-1"},
		{method: http.MethodPost, path: "/dlq/rec-1/replay"},
		{method: http.MethodDelete, path: "/dlq/rec-1"},
	}

	scopedAC := &auth.AuthContext{
		Roles: []auth.Role{auth.RoleProjectAdmin},
		CollectorGrants: []auth.CollectorGrant{{
			Collector:    "collector-a",
			Environments: []string{"prod"},
			Permissions:  map[auth.Permission]bool{auth.PermProjectAdmin: true, auth.PermEventsRead: true, auth.PermEventsWrite: true, auth.PermEventsDelete: true, auth.PermLogsWrite: true},
		}},
	}
	unscopedAC := &auth.AuthContext{
		Roles: []auth.Role{auth.RoleProjectAdmin},
	}

	for _, tc := range globalRoutes {
		t.Run(tc.method+"_"+tc.path, func(t *testing.T) {
			handlers := &routeTestHandlers{}
			mux := BuildMux("", "/health", "/ready", "/metrics", false, nil, nil, handlers, nil, nil, "collector-a")

			// Canonical route must return 400 scoped_operation_unsupported even when auth is disabled.
			canonicalRec := httptest.NewRecorder()
			mux.ServeHTTP(canonicalRec, httptest.NewRequest(tc.method, "/collectors/collector-a"+tc.path, nil))
			if canonicalRec.Code != http.StatusBadRequest {
				t.Fatalf("canonical %s %s status = %d, want %d (body=%s)", tc.method, tc.path, canonicalRec.Code, http.StatusBadRequest, canonicalRec.Body.String())
			}
			if canonicalRec.Body.String() != "{\"error\":\"scoped_operation_unsupported\"}\n" {
				t.Fatalf("canonical %s %s body = %q, want scoped_operation_unsupported", tc.method, tc.path, canonicalRec.Body.String())
			}
			if handlers.seen {
				t.Fatalf("canonical %s %s unexpectedly invoked handler", tc.method, tc.path)
			}

			// Legacy route with collector-scoped principal must return 400 scoped_operation_unsupported.
			scopedReq := httptest.NewRequest(tc.method, tc.path, nil)
			scopedReq = scopedReq.WithContext(auth.WithAuthContext(scopedReq.Context(), scopedAC))
			scopedRec := httptest.NewRecorder()
			mux.ServeHTTP(scopedRec, scopedReq)
			if scopedRec.Code != http.StatusBadRequest {
				t.Fatalf("legacy scoped %s %s status = %d, want %d (body=%s)", tc.method, tc.path, scopedRec.Code, http.StatusBadRequest, scopedRec.Body.String())
			}
			if scopedRec.Body.String() != "{\"error\":\"scoped_operation_unsupported\"}\n" {
				t.Fatalf("legacy scoped %s %s body = %q, want scoped_operation_unsupported", tc.method, tc.path, scopedRec.Body.String())
			}
			if handlers.seen {
				t.Fatalf("legacy scoped %s %s unexpectedly invoked handler", tc.method, tc.path)
			}

			// Legacy route with unscoped principal must reach the handler.
			unscopedReq := httptest.NewRequest(tc.method, tc.path, nil)
			unscopedReq = unscopedReq.WithContext(auth.WithAuthContext(unscopedReq.Context(), unscopedAC))
			unscopedRec := httptest.NewRecorder()
			mux.ServeHTTP(unscopedRec, unscopedReq)
			if unscopedRec.Code != http.StatusOK {
				t.Fatalf("legacy unscoped %s %s status = %d, want %d", tc.method, tc.path, unscopedRec.Code, http.StatusOK)
			}
		})
	}
}

type noopKeyStore struct{}

func (noopKeyStore) FindByKeyID(context.Context, string) (*auth.KeyRecord, error) {
	return nil, nil
}

func TestBuildMuxWebSocketTicketRestrictions(t *testing.T) {
	wsTickets := auth.NewWebSocketTicketStore(30 * time.Second)
	cache := auth.NewMemoryKeyCache(time.Minute, time.Second)
	defer cache.Close()

	var keyCreateCalled, deleteEventsCalled, lqlQueryCalled, tailCalled bool
	handlers := &routeTestHandlers{}
	tailHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tailCalled = true
		ac := auth.GetAuthContext(r.Context())
		if ac == nil {
			t.Error("tail handler missing auth context")
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if len(ac.Roles) != 0 {
			t.Errorf("tail handler received non-empty roles: %v", ac.Roles)
		}
		if !ac.HasPermission(auth.PermEventsRead) {
			t.Errorf("tail handler missing %q permission", auth.PermEventsRead)
		}
		if ac.HasPermission(auth.PermProjectAdmin) || ac.HasPermission(auth.PermEventsDelete) {
			t.Errorf("tail handler received elevated permissions: %v", ac.Permissions)
		}
		w.WriteHeader(http.StatusOK)
	})

	// Wrap handlers to track sensitive handler invocations explicitly.
	trackingHandlers := &wsTicketTestHandlers{
		routeTestHandlers: handlers,
		onKeyCreate:       func() { keyCreateCalled = true },
		onDeleteEvents:    func() { deleteEventsCalled = true },
		onLQLQuery:        func() { lqlQueryCalled = true },
	}

	mux := BuildMux(
		"",
		"/health",
		"/ready",
		"/metrics",
		false,
		nil,
		tailHandler,
		trackingHandlers,
		auth.MakeRouteProtector(),
		nil,
		"default",
	)
	wrapped := auth.Middleware(
		noopKeyStore{},
		cache,
		[]byte("test-server-secret"),
		auth.WithWebSocketTicketStore(wsTickets, "default"),
	)(mux)

	adminAC := &auth.AuthContext{
		APIKeyID:    "kadmin1",
		KeyKind:     auth.KeyKindSecret,
		Roles:       []auth.Role{auth.RoleProjectAdmin},
		Permissions: auth.ExpandRoles([]auth.Role{auth.RoleProjectAdmin}),
	}

	makeUpgradeReq := func(method, target, ticket string) *http.Request {
		req := httptest.NewRequest(method, target, nil)
		req.Header.Set("Upgrade", "websocket")
		req.Header.Set("Connection", "upgrade")
		proto := auth.WebSocketAuthProtocolPrefix + base64.RawURLEncoding.EncodeToString([]byte(ticket))
		req.Header.Set("Sec-WebSocket-Protocol", auth.WebSocketTailProtocol+", "+proto)
		return req
	}

	disallowedRoutes := []struct {
		method string
		path   string
	}{
		{method: http.MethodPost, path: "/keys"},
		{method: http.MethodDelete, path: "/events/evt-123"},
		{method: http.MethodPost, path: "/lql/query"},
	}

	for _, tc := range disallowedRoutes {
		t.Run("reject_"+tc.method+"_"+tc.path, func(t *testing.T) {
			keyCreateCalled, deleteEventsCalled, lqlQueryCalled = false, false, false
			ticket, _, err := wsTickets.Issue(adminAC, "default", "")
			if err != nil {
				t.Fatalf("wsTickets.Issue: %v", err)
			}
			rec := httptest.NewRecorder()
			wrapped.ServeHTTP(rec, makeUpgradeReq(tc.method, tc.path, ticket))
			if rec.Code != http.StatusUnauthorized && rec.Code != http.StatusForbidden {
				t.Fatalf("%s %s status = %d, want 401 or 403", tc.method, tc.path, rec.Code)
			}
			if keyCreateCalled {
				t.Fatalf("HandleKeyCreate was unexpectedly invoked on %s %s", tc.method, tc.path)
			}
			if deleteEventsCalled {
				t.Fatalf("HandleDeleteEvents was unexpectedly invoked on %s %s", tc.method, tc.path)
			}
			if lqlQueryCalled {
				t.Fatalf("HandleLQLQuery was unexpectedly invoked on %s %s", tc.method, tc.path)
			}
		})
	}

	t.Run("allow_legacy_GET_ws_tail_once_and_reject_replay", func(t *testing.T) {
		tailCalled = false
		ticket, _, err := wsTickets.Issue(adminAC, "default", "")
		if err != nil {
			t.Fatalf("wsTickets.Issue: %v", err)
		}
		rec := httptest.NewRecorder()
		wrapped.ServeHTTP(rec, makeUpgradeReq(http.MethodGet, "/ws/tail", ticket))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /ws/tail status = %d, want 200", rec.Code)
		}
		if !tailCalled {
			t.Fatal("expected tail handler to be called for valid legacy ticket")
		}

		// Replay must be rejected with 401.
		tailCalled = false
		replayRec := httptest.NewRecorder()
		wrapped.ServeHTTP(replayRec, makeUpgradeReq(http.MethodGet, "/ws/tail", ticket))
		if replayRec.Code != http.StatusUnauthorized {
			t.Fatalf("replay GET /ws/tail status = %d, want 401", replayRec.Code)
		}
		if tailCalled {
			t.Fatal("tail handler must not be invoked on replayed ticket")
		}
	})

	t.Run("allow_canonical_GET_collectors_ws_tail_once_and_reject_replay", func(t *testing.T) {
		tailCalled = false
		ticket, _, err := wsTickets.Issue(adminAC, "orders", "prod")
		if err != nil {
			t.Fatalf("wsTickets.Issue: %v", err)
		}
		rec := httptest.NewRecorder()
		wrapped.ServeHTTP(rec, makeUpgradeReq(http.MethodGet, "/collectors/orders/ws/tail?environment=prod", ticket))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /collectors/orders/ws/tail status = %d, want 200", rec.Code)
		}
		if !tailCalled {
			t.Fatal("expected tail handler to be called for valid canonical ticket")
		}

		// Replay must be rejected with 401.
		tailCalled = false
		replayRec := httptest.NewRecorder()
		wrapped.ServeHTTP(replayRec, makeUpgradeReq(http.MethodGet, "/collectors/orders/ws/tail?environment=prod", ticket))
		if replayRec.Code != http.StatusUnauthorized {
			t.Fatalf("replay GET /collectors/orders/ws/tail status = %d, want 401", replayRec.Code)
		}
		if tailCalled {
			t.Fatal("tail handler must not be invoked on replayed canonical ticket")
		}
	})
}

type wsTicketTestHandlers struct {
	*routeTestHandlers
	onKeyCreate    func()
	onDeleteEvents func()
	onLQLQuery     func()
}

func (h *wsTicketTestHandlers) HandleKeyCreate(w http.ResponseWriter, r *http.Request) {
	if h.onKeyCreate != nil {
		h.onKeyCreate()
	}
	h.routeTestHandlers.HandleKeyCreate(w, r)
}

func (h *wsTicketTestHandlers) HandleDeleteEvents(w http.ResponseWriter, r *http.Request) {
	if h.onDeleteEvents != nil {
		h.onDeleteEvents()
	}
	h.routeTestHandlers.HandleDeleteEvents(w, r)
}

func (h *wsTicketTestHandlers) HandleLQLQuery(w http.ResponseWriter, r *http.Request) {
	if h.onLQLQuery != nil {
		h.onLQLQuery()
	}
	h.routeTestHandlers.HandleLQLQuery(w, r)
}
