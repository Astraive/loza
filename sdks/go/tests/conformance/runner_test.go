package conformance

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/astraive/loza/sdks/go"
	"github.com/astraive/loza/sdks/go/src/core"
)

var allManifestCategories = []string{
	"valid",
	"loose_only_valid",
	"invalid",
	"strict_only_invalid",
	"invalid_ingest",
	"invalid_collector_response",
	"invalid_limits",
	"emitted_shape",
	"collector_ack_behavior",
	"ingest_envelopes",
	"config_precedence",
	"sdk_equivalence",
	"behavioral_batching",
	"behavioral_retries",
	"behavioral_redaction",
	"behavioral_context_propagation",
	"behavioral_idempotency",
	"behavioral_error_handling",
	"behavioral_config_precedence",
	"behavioral_flush_shutdown",
}

type fixture struct {
	Event   string            `json:"event"`
	Outcome string            `json:"outcome"`
	Attrs   map[string]string `json:"attrs"`
}

type conformanceManifest struct {
	Version                    string   `json:"version"`
	ProductVersion             string   `json:"product_version"`
	StrictSchema               string   `json:"strict_schema"`
	LooseSchema                string   `json:"loose_schema"`
	Valid                      []string `json:"valid"`
	LooseOnlyValid             []string `json:"loose_only_valid"`
	Invalid                    []string `json:"invalid"`
	StrictOnlyInvalid          []string `json:"strict_only_invalid"`
	InvalidIngest              []string `json:"invalid_ingest"`
	InvalidCollectorResponse   []string `json:"invalid_collector_response"`
	InvalidLimits              []string `json:"invalid_limits"`
	EmittedShape               []string `json:"emitted_shape"`
	CollectorAckBehavior       []string `json:"collector_ack_behavior"`
	IngestEnvelopes            []string `json:"ingest_envelopes"`
	ConfigPrecedence           []string `json:"config_precedence"`
	SDKEquivalence             []string `json:"sdk_equivalence"`
	BehavioralBatching         []string `json:"behavioral_batching"`
	BehavioralRetries          []string `json:"behavioral_retries"`
	BehavioralRedaction        []string `json:"behavioral_redaction"`
	BehavioralContextPropagate []string `json:"behavioral_context_propagation"`
	BehavioralIdempotency      []string `json:"behavioral_idempotency"`
	BehavioralErrorHandling    []string `json:"behavioral_error_handling"`
	BehavioralConfigPrecedence []string `json:"behavioral_config_precedence"`
	BehavioralFlushShutdown    []string `json:"behavioral_flush_shutdown"`
}

func specRoot() string {
	return filepath.Join("..", "..", "..", "..", "spec")
}

func loadManifest(t *testing.T) (conformanceManifest, string, map[string]any) {
	t.Helper()
	manifestPath := filepath.Join(specRoot(), "conformance", "manifest.json")
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read manifest %s: %v", manifestPath, err)
	}
	var m conformanceManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("unmarshal manifest: %v", err)
	}
	var rawMap map[string]any
	if err := json.Unmarshal(raw, &rawMap); err != nil {
		t.Fatalf("unmarshal manifest map: %v", err)
	}
	return m, filepath.Dir(manifestPath), rawMap
}

func resolveManifestPaths(manifestDir string, rels []string) []string {
	out := make([]string, 0, len(rels))
	for _, rel := range rels {
		out = append(out, filepath.Clean(filepath.Join(manifestDir, rel)))
	}
	return out
}

type schemaSpec struct {
	allowedKinds  map[string]bool
	allowedLevels map[string]bool
	allowedProps  map[string]bool
}

func loadSchemaSpec(t *testing.T, manifestDir string, schemaRel string) schemaSpec {
	t.Helper()
	basePath := filepath.Join(specRoot(), "schemas", "json", "event.schema.json")
	baseRaw, err := os.ReadFile(basePath)
	if err != nil {
		t.Fatalf("read base event schema: %v", err)
	}
	var baseDoc map[string]any
	if err := json.Unmarshal(baseRaw, &baseDoc); err != nil {
		t.Fatalf("parse base event schema: %v", err)
	}

	targetPath := filepath.Clean(filepath.Join(manifestDir, schemaRel))
	targetRaw, err := os.ReadFile(targetPath)
	if err != nil {
		t.Fatalf("read manifest schema %s: %v", targetPath, err)
	}
	var targetDoc map[string]any
	if err := json.Unmarshal(targetRaw, &targetDoc); err != nil {
		t.Fatalf("parse manifest schema %s: %v", targetPath, err)
	}

	spec := schemaSpec{
		allowedKinds:  map[string]bool{},
		allowedLevels: map[string]bool{},
		allowedProps:  map[string]bool{},
	}
	if props, ok := baseDoc["properties"].(map[string]any); ok {
		for k := range props {
			spec.allowedProps[k] = true
		}
		if kindProp, ok := props["kind"].(map[string]any); ok {
			if enums, ok := kindProp["enum"].([]any); ok {
				for _, e := range enums {
					if s, ok := e.(string); ok {
						spec.allowedKinds[s] = true
					}
				}
			}
		}
		if levelProp, ok := props["level"].(map[string]any); ok {
			if enums, ok := levelProp["enum"].([]any); ok {
				for _, e := range enums {
					if s, ok := e.(string); ok {
						spec.allowedLevels[s] = true
					}
				}
			}
		}
	}
	if props, ok := targetDoc["properties"].(map[string]any); ok {
		for k := range props {
			spec.allowedProps[k] = true
		}
	}
	return spec
}

func validateEventPayload(payload map[string]any, spec schemaSpec, strict bool) bool {
	if payload == nil {
		return false
	}
	if v, ok := payload["schema_version"].(string); !ok || v != "v1" {
		return false
	}
	if v, ok := payload["event_version"].(string); !ok || v != "v1" {
		return false
	}
	if v, ok := payload["event_id"].(string); !ok || strings.TrimSpace(v) == "" {
		return false
	}
	if ts, ok := payload["timestamp"].(string); !ok {
		return false
	} else if _, err := time.Parse(time.RFC3339Nano, ts); err != nil {
		return false
	}
	switch svc := payload["service"].(type) {
	case string:
		if strings.TrimSpace(svc) == "" {
			return false
		}
	case map[string]any:
		if name, ok := svc["name"].(string); !ok || strings.TrimSpace(name) == "" {
			return false
		}
	default:
		return false
	}
	eventName, _ := payload["event"].(string)
	if !strict && strings.TrimSpace(eventName) == "" {
		eventName, _ = payload["event_type"].(string)
	}
	if strings.TrimSpace(eventName) == "" {
		return false
	}
	kind, ok := payload["kind"].(string)
	if !ok || !spec.allowedKinds[kind] {
		return false
	}
	if level, exists := payload["level"]; exists {
		lvlStr, ok := level.(string)
		if !ok || !spec.allowedLevels[lvlStr] {
			return false
		}
	}
	if dur, exists := payload["duration_ms"]; exists {
		num, ok := dur.(float64)
		if !ok || num < 0 {
			return false
		}
	}
	if strict {
		if _, hasAlias := payload["event_type"]; hasAlias {
			return false
		}
		for k := range payload {
			if !spec.allowedProps[k] {
				return false
			}
		}
	}
	return true
}

func lookupDotPath(obj map[string]any, dotPath string) (any, bool) {
	var cur any = obj
	for _, seg := range strings.Split(dotPath, ".") {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		v, exists := m[seg]
		if !exists {
			return nil, false
		}
		cur = v
	}
	return cur, true
}

func lookupPayloadAttr(payload map[string]any, key string) (any, bool) {
	if v, ok := lookupDotPath(payload, key); ok {
		return v, true
	}
	if attrs, ok := payload["attrs"].(map[string]any); ok {
		if v, exists := attrs[key]; exists {
			return v, true
		}
		if v, ok := lookupDotPath(attrs, key); ok {
			return v, true
		}
	}
	return nil, false
}

func makeAttrs(raw map[string]any) []loza.Attr {
	attrs := make([]loza.Attr, 0, len(raw))
	for k, v := range raw {
		switch tv := v.(type) {
		case string:
			attrs = append(attrs, loza.String(k, tv))
		case float64:
			attrs = append(attrs, loza.Float64(k, tv))
		case bool:
			attrs = append(attrs, loza.Bool(k, tv))
		default:
			attrs = append(attrs, loza.Any(k, tv))
		}
	}
	return attrs
}

// fixtureMismatch describes how an emitted event differs from fx. An empty
// string means the payload matches. Keeping this as a pure helper lets the
// conformance runner assert emitted payloads and lets tests prove the check
// actually detects wrong outcomes, events and attrs.
func fixtureMismatch(ev *loza.Event, fx fixture) string {
	if ev == nil {
		return "no emitted event"
	}
	for _, field := range []struct{ key, want string }{
		{"event", fx.Event},
		{"outcome", fx.Outcome},
	} {
		got, ok := ev.Get(field.key)
		if !ok || fmt.Sprint(got) != field.want {
			return fmt.Sprintf("%s: expected %q, got %v", field.key, field.want, got)
		}
	}
	for k, want := range fx.Attrs {
		got, ok := ev.Get(k)
		if !ok {
			// Canonical-named keys (e.g. status_code) are relocated under
			// "attrs." by the duplicate-field policy used in this runner.
			got, ok = ev.Get("attrs." + k)
		}
		if !ok {
			return fmt.Sprintf("attr %q missing from emitted event", k)
		}
		if value := fmt.Sprint(got); value != want {
			return fmt.Sprintf("attr %q: expected %q, got %q", k, want, value)
		}
	}
	return ""
}

func TestConformanceFixtures(t *testing.T) {
	t.Run("local_regression_cases", func(t *testing.T) {
		files, err := filepath.Glob(filepath.Join("cases", "*.json"))
		if err != nil {
			t.Fatalf("glob: %v", err)
		}
		if len(files) == 0 {
			t.Fatalf("no local fixture files found")
		}

		sink, store := loza.MemorySink()
		// Keep attrs whose names collide with canonical fields (e.g. status_code)
		// instead of silently dropping them, so every fixture attr can be checked.
		cfg := loza.Test().WithSink(sink).WithDuplicatePolicy(loza.KeepBoth)
		if err := loza.Configure(cfg); err != nil {
			t.Fatalf("configure: %v", err)
		}

		for _, file := range files {
			t.Run(filepath.Base(file), func(t *testing.T) {
				raw, err := os.ReadFile(file)
				if err != nil {
					t.Fatalf("read fixture: %v", err)
				}
				var fx fixture
				if err := json.Unmarshal(raw, &fx); err != nil {
					t.Fatalf("unmarshal fixture: %v", err)
				}

				store.Clear()
				ctx := loza.StartEvent(context.Background(), loza.Params{Event: fx.Event})
				var attrs []loza.Attr
				for k, v := range fx.Attrs {
					attrs = append(attrs, loza.String(k, v))
				}
				if err := loza.Enrich(ctx, attrs...); err != nil {
					t.Fatalf("enrich: %v", err)
				}
				if err := loza.Finish(ctx, fx.Outcome); err != nil {
					t.Fatalf("finish: %v", err)
				}
				if err := loza.Emit(ctx); err != nil {
					t.Fatalf("emit: %v", err)
				}

				events := store.Events()
				if len(events) != 1 {
					t.Fatalf("expected exactly one emitted event, got %d", len(events))
				}
				if mismatch := fixtureMismatch(events[0], fx); mismatch != "" {
					t.Fatalf("emitted payload does not match fixture: %s", mismatch)
				}
			})
		}
	})

	manifest, manifestDir, rawMap := loadManifest(t)
	strictSpec := loadSchemaSpec(t, manifestDir, manifest.StrictSchema)
	looseSpec := loadSchemaSpec(t, manifestDir, manifest.LooseSchema)

	t.Run("manifest_categories_present", func(t *testing.T) {
		if manifest.ProductVersion != "0.4.1" {
			t.Fatalf("expected product_version 0.4.1, got %q", manifest.ProductVersion)
		}
		if !strings.HasPrefix(manifest.StrictSchema, "../schemas/json/") {
			t.Fatalf("expected canonical strict_schema path, got %q", manifest.StrictSchema)
		}
		if !strings.HasPrefix(manifest.LooseSchema, "../schemas/json/") {
			t.Fatalf("expected canonical loose_schema path, got %q", manifest.LooseSchema)
		}
		for _, cat := range allManifestCategories {
			items, ok := rawMap[cat].([]any)
			if !ok || len(items) == 0 {
				t.Fatalf("expected non-empty manifest category %q", cat)
			}
			for _, item := range items {
				p := filepath.Clean(filepath.Join(manifestDir, fmt.Sprint(item)))
				if _, err := os.Stat(p); err != nil {
					t.Fatalf("manifest category %q references missing fixture %s: %v", cat, p, err)
				}
			}
		}
	})

	t.Run("valid", func(t *testing.T) {
		for _, path := range resolveManifestPaths(manifestDir, manifest.Valid) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			var payload map[string]any
			if err := json.Unmarshal(raw, &payload); err != nil {
				t.Fatalf("unmarshal %s: %v", path, err)
			}
			if !validateEventPayload(payload, looseSpec, false) {
				t.Fatalf("loose validation failed for %s", path)
			}
			if !validateEventPayload(payload, strictSpec, true) {
				t.Fatalf("strict validation failed for %s", path)
			}
		}
	})

	t.Run("loose_only_valid_and_strict_only_invalid", func(t *testing.T) {
		paths := append(
			resolveManifestPaths(manifestDir, manifest.LooseOnlyValid),
			resolveManifestPaths(manifestDir, manifest.StrictOnlyInvalid)...,
		)
		for _, path := range paths {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			var payload map[string]any
			if err := json.Unmarshal(raw, &payload); err != nil {
				t.Fatalf("unmarshal %s: %v", path, err)
			}
			if !validateEventPayload(payload, looseSpec, false) {
				t.Fatalf("expected loose pass for %s", path)
			}
			if validateEventPayload(payload, strictSpec, true) {
				t.Fatalf("expected strict failure for %s", path)
			}
		}
	})

	t.Run("invalid_categories", func(t *testing.T) {
		for _, path := range resolveManifestPaths(manifestDir, manifest.Invalid) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			var payload map[string]any
			if err := json.Unmarshal(raw, &payload); err != nil {
				t.Fatalf("unmarshal %s: %v", path, err)
			}
			if validateEventPayload(payload, looseSpec, false) {
				t.Fatalf("expected loose failure for %s", path)
			}
			if validateEventPayload(payload, strictSpec, true) {
				t.Fatalf("expected strict failure for %s", path)
			}
		}

		for _, path := range resolveManifestPaths(manifestDir, manifest.InvalidIngest) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			if err := core.ValidateIngestEnvelopeBytes(raw, false); err == nil {
				t.Fatalf("expected invalid ingest fixture %s to fail", path)
			}
		}

		allowedCollectorStatus := map[string]bool{
			"accepted": true, "partial": true, "rejected": true, "invalid": true, "quarantined": true,
		}
		for _, path := range resolveManifestPaths(manifestDir, manifest.InvalidCollectorResponse) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			var payload map[string]any
			if err := json.Unmarshal(raw, &payload); err != nil {
				t.Fatalf("unmarshal %s: %v", path, err)
			}
			status, _ := payload["status"].(string)
			if allowedCollectorStatus[status] {
				t.Fatalf("expected invalid collector status in %s, got %q", path, status)
			}
		}

		for _, path := range resolveManifestPaths(manifestDir, manifest.InvalidLimits) {
			info, err := os.Stat(path)
			if err != nil {
				t.Fatalf("stat %s: %v", path, err)
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			var payload map[string]any
			_ = json.Unmarshal(raw, &payload)
			msg, _ := payload["message"].(string)
			if info.Size() <= 65536 && len(msg) < 800 {
				t.Fatalf("expected oversized fixture %s", path)
			}
		}
	})

	t.Run("emitted_shape", func(t *testing.T) {
		for _, path := range resolveManifestPaths(manifestDir, manifest.EmittedShape) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			var fx struct {
				Params struct {
					Service    string `json:"service"`
					Event      string `json:"event"`
					Kind       string `json:"kind"`
					Method     string `json:"method"`
					Path       string `json:"path"`
					Route      string `json:"route"`
					StatusCode int    `json:"status_code"`
				} `json:"params"`
				Attrs  map[string]any `json:"attrs"`
				Finish struct {
					Outcome string `json:"outcome"`
				} `json:"finish"`
				Expected struct {
					Present []string       `json:"present"`
					Equals  map[string]any `json:"equals"`
				} `json:"expected"`
			}
			if err := json.Unmarshal(raw, &fx); err != nil {
				t.Fatalf("unmarshal %s: %v", path, err)
			}
			sink, store := loza.MemorySink()
			logger, err := loza.New(loza.Test().WithService(fx.Params.Service).WithSink(sink).WithAsync(false))
			if err != nil {
				t.Fatalf("new logger: %v", err)
			}
			ctx := logger.StartEvent(context.Background(), loza.Params{
				Service:    fx.Params.Service,
				Event:      fx.Params.Event,
				Kind:       fx.Params.Kind,
				Method:     fx.Params.Method,
				Path:       fx.Params.Path,
				Route:      fx.Params.Route,
				StatusCode: fx.Params.StatusCode,
			})
			_ = logger.Enrich(ctx, makeAttrs(fx.Attrs)...)
			_ = logger.Finish(ctx, fx.Finish.Outcome)
			_ = logger.Emit(ctx)

			var payload map[string]any
			if err := json.Unmarshal(store.Raw()[0], &payload); err != nil {
				t.Fatalf("unmarshal emitted: %v", err)
			}
			if !validateEventPayload(payload, strictSpec, true) {
				t.Fatalf("emitted shape failed strict schema validation")
			}
			for _, fieldPath := range fx.Expected.Present {
				if _, ok := lookupDotPath(payload, fieldPath); !ok {
					t.Fatalf("missing expected field %q", fieldPath)
				}
			}
			for fieldPath, want := range fx.Expected.Equals {
				got, ok := lookupDotPath(payload, fieldPath)
				if !ok || fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("field %q: expected %v, got %v (present=%t)", fieldPath, want, got, ok)
				}
			}
		}
	})

	t.Run("collector_ack_behavior", func(t *testing.T) {
		for _, path := range resolveManifestPaths(manifestDir, manifest.CollectorAckBehavior) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			var generic map[string]any
			if err := json.Unmarshal(raw, &generic); err != nil {
				t.Fatalf("unmarshal %s: %v", path, err)
			}
			if _, hasResp := generic["response"]; !hasResp {
				if _, ok := generic["status"].(string); !ok {
					t.Fatalf("collector ack fixture missing status: %s", path)
				}
				continue
			}
			var fx struct {
				HTTPStatus int             `json:"http_status"`
				Response   json.RawMessage `json:"response"`
				Expected   struct {
					Outcome         string `json:"outcome"`
					MessageContains string `json:"message_contains"`
				} `json:"expected"`
			}
			if err := json.Unmarshal(raw, &fx); err != nil {
				t.Fatalf("unmarshal ack fixture %s: %v", path, err)
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(fx.HTTPStatus)
				_, _ = w.Write(fx.Response)
			}))
			sink, err := loza.CollectorSink(loza.CollectorSinkConfig{
				Endpoint:          srv.URL,
				MaxRetries:        0,
				MaxBackoff:        10 * time.Millisecond,
				Timeout:           2 * time.Second,
				ConnectionTimeout: 2 * time.Second,
				Service:           "checkout",
			})
			if err != nil {
				srv.Close()
				t.Fatalf("collector sink: %v", err)
			}
			ev := &loza.Event{Service: "checkout", Event: "payment.completed"}
			err = sink.WriteEvent(context.Background(), []byte(`{"event_id":"evt_1","service":"checkout","event":"payment.completed"}`), ev)
			srv.Close()
			if fx.Expected.Outcome == "success" {
				if err != nil {
					t.Fatalf("%s: expected success, got %v", filepath.Base(path), err)
				}
			} else {
				if err == nil {
					t.Fatalf("%s: expected failure", filepath.Base(path))
				}
				if fx.Expected.MessageContains != "" && !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(fx.Expected.MessageContains)) {
					t.Fatalf("%s: expected error containing %q, got %v", filepath.Base(path), fx.Expected.MessageContains, err)
				}
			}
		}
	})

	t.Run("ingest_envelopes", func(t *testing.T) {
		for _, path := range resolveManifestPaths(manifestDir, manifest.IngestEnvelopes) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			var fx map[string]any
			if err := json.Unmarshal(raw, &fx); err != nil {
				t.Fatalf("unmarshal %s: %v", path, err)
			}
			mode, _ := fx["mode"].(string)
			switch mode {
			case "wrapped_batch":
				bodyBytes, _ := json.Marshal(fx["body"])
				if err := core.ValidateIngestEnvelopeBytes(bodyBytes, false); err != nil {
					t.Fatalf("wrapped_batch invalid: %v", err)
				}
			case "single_event":
				body, _ := fx["body"].(map[string]any)
				if !validateEventPayload(body, looseSpec, false) {
					t.Fatalf("single_event invalid in %s", path)
				}
			case "ndjson":
				lines, _ := fx["body_lines"].([]any)
				if len(lines) == 0 {
					t.Fatalf("ndjson missing body_lines in %s", path)
				}
				for _, line := range lines {
					var ev map[string]any
					if err := json.Unmarshal([]byte(fmt.Sprint(line)), &ev); err != nil {
						t.Fatalf("ndjson line parse error: %v", err)
					}
					if !validateEventPayload(ev, looseSpec, false) {
						t.Fatalf("ndjson event invalid in %s", path)
					}
				}
			}
		}
	})

	t.Run("sdk_equivalence", func(t *testing.T) {
		for _, path := range resolveManifestPaths(manifestDir, manifest.SDKEquivalence) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			var fx map[string]any
			if err := json.Unmarshal(raw, &fx); err != nil {
				t.Fatalf("unmarshal %s: %v", path, err)
			}
			sink, store := loza.MemorySink()
			logger, err := loza.New(loza.Test().WithService(fmt.Sprint(fx["service"])).WithSink(sink).WithAsync(false))
			if err != nil {
				t.Fatalf("new logger: %v", err)
			}
			level := loza.LevelInfo
			switch strings.ToLower(fmt.Sprint(fx["level"])) {
			case "debug":
				level = loza.LevelDebug
			case "warn":
				level = loza.LevelWarn
			case "error":
				level = loza.LevelError
			case "fatal":
				level = loza.LevelFatal
			}
			ctx := logger.StartEvent(context.Background(), loza.Params{
				Service: fmt.Sprint(fx["service"]),
				Event:   fmt.Sprint(fx["event"]),
				Kind:    fmt.Sprint(fx["kind"]),
				Level:   level,
			})
			if attrs, ok := fx["attrs"].(map[string]any); ok {
				_ = logger.Enrich(ctx, makeAttrs(attrs)...)
			}
			_ = logger.Finish(ctx, fmt.Sprint(fx["outcome"]))
			_ = logger.Emit(ctx)
			var emitted map[string]any
			if err := json.Unmarshal(store.Raw()[0], &emitted); err != nil {
				t.Fatalf("unmarshal emitted: %v", err)
			}
			if !validateEventPayload(emitted, strictSpec, true) {
				t.Fatalf("sdk_equivalence event failed strict schema validation")
			}
			if divs := eventFixtureDivergences(emitted, fx); len(divs) > 0 {
				t.Fatalf("sdk_equivalence divergences: %v", divs)
			}
		}
	})

	t.Run("behavioral_batching", func(t *testing.T) {
		for _, path := range resolveManifestPaths(manifestDir, manifest.BehavioralBatching) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			var fx struct {
				Config struct {
					Service   string `json:"service"`
					BatchSize int    `json:"batch_size"`
				} `json:"config"`
				Events []struct {
					Params struct {
						Service string `json:"service"`
						Event   string `json:"event"`
						Kind    string `json:"kind"`
					} `json:"params"`
					Attrs  map[string]any `json:"attrs"`
					Finish struct {
						Outcome string `json:"outcome"`
					} `json:"finish"`
				} `json:"events"`
				Expected struct {
					APIVersion    string   `json:"api_version"`
					SourceService string   `json:"source_service"`
					EventsCount   int      `json:"events_count"`
					EventNames    []string `json:"event_names"`
				} `json:"expected"`
			}
			if err := json.Unmarshal(raw, &fx); err != nil {
				t.Fatalf("unmarshal %s: %v", path, err)
			}
			var mu sync.Mutex
			var captured []map[string]any
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var reader io.Reader = r.Body
				if r.Header.Get("Content-Encoding") == "gzip" {
					gz, err := gzip.NewReader(r.Body)
					if err == nil {
						defer gz.Close()
						reader = gz
					}
				}
				body, _ := io.ReadAll(reader)
				var env map[string]any
				_ = json.Unmarshal(body, &env)
				mu.Lock()
				captured = append(captured, env)
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusAccepted)
				_, _ = fmt.Fprintf(w, `{"status":"accepted","accepted":%d,"rejected":0}`, len(fx.Events))
			}))
			defer srv.Close()

			sink, err := loza.CollectorSink(loza.CollectorSinkConfig{
				Endpoint:          srv.URL,
				MaxRetries:        0,
				Timeout:           2 * time.Second,
				ConnectionTimeout: 2 * time.Second,
				Service:           fx.Config.Service,
			})
			if err != nil {
				t.Fatalf("collector sink: %v", err)
			}
			memSink, store := loza.MemorySink()
			logger, err := loza.New(loza.Test().WithService(fx.Config.Service).WithSink(memSink).WithAsync(false))
			if err != nil {
				t.Fatalf("new logger: %v", err)
			}
			for _, item := range fx.Events {
				ctx := logger.StartEvent(context.Background(), loza.Params{
					Service: item.Params.Service,
					Event:   item.Params.Event,
					Kind:    item.Params.Kind,
				})
				_ = logger.Enrich(ctx, makeAttrs(item.Attrs)...)
				_ = logger.Finish(ctx, item.Finish.Outcome)
				_ = logger.Emit(ctx)
			}
			for _, rawEv := range store.Raw() {
				ev := &loza.Event{Service: fx.Config.Service}
				if err := sink.WriteEvent(context.Background(), rawEv, ev); err != nil {
					t.Fatalf("collector write: %v", err)
				}
			}

			mu.Lock()
			defer mu.Unlock()
			var gotNames []string
			for _, env := range captured {
				if env["api_version"] != fx.Expected.APIVersion {
					t.Fatalf("expected api_version %q, got %v", fx.Expected.APIVersion, env["api_version"])
				}
				src, _ := env["source"].(map[string]any)
				if src["service"] != fx.Expected.SourceService {
					t.Fatalf("expected source.service %q, got %v", fx.Expected.SourceService, src["service"])
				}
				evs, _ := env["events"].([]any)
				for _, e := range evs {
					em, _ := e.(map[string]any)
					gotNames = append(gotNames, fmt.Sprint(em["event"]))
				}
			}
			if len(gotNames) != fx.Expected.EventsCount {
				t.Fatalf("expected %d delivered events, got %d", fx.Expected.EventsCount, len(gotNames))
			}
			for i, want := range fx.Expected.EventNames {
				if gotNames[i] != want {
					t.Fatalf("event[%d]: expected %q, got %q", i, want, gotNames[i])
				}
			}
		}
	})

	t.Run("behavioral_retries", func(t *testing.T) {
		for _, path := range resolveManifestPaths(manifestDir, manifest.BehavioralRetries) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			var fx struct {
				Config struct {
					Service    string `json:"service"`
					MaxRetries int    `json:"max_retries"`
				} `json:"config"`
				Transport struct {
					Responses []struct {
						HTTPStatus int             `json:"http_status"`
						Body       json.RawMessage `json:"body"`
					} `json:"responses"`
				} `json:"transport"`
				Params struct {
					Service string `json:"service"`
					Event   string `json:"event"`
					Kind    string `json:"kind"`
				} `json:"params"`
				Attrs  map[string]any `json:"attrs"`
				Finish struct {
					Outcome string `json:"outcome"`
				} `json:"finish"`
				Expected struct {
					Outcome  string `json:"outcome"`
					Attempts int    `json:"attempts"`
				} `json:"expected"`
			}
			if err := json.Unmarshal(raw, &fx); err != nil {
				t.Fatalf("unmarshal %s: %v", path, err)
			}
			var mu sync.Mutex
			attempts := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				idx := attempts
				if idx >= len(fx.Transport.Responses) {
					idx = len(fx.Transport.Responses) - 1
				}
				attempts++
				mu.Unlock()
				resp := fx.Transport.Responses[idx]
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(resp.HTTPStatus)
				_, _ = w.Write(resp.Body)
			}))
			defer srv.Close()

			sink, err := loza.CollectorSink(loza.CollectorSinkConfig{
				Endpoint:          srv.URL,
				MaxRetries:        fx.Config.MaxRetries,
				MaxBackoff:        5 * time.Millisecond,
				Timeout:           2 * time.Second,
				ConnectionTimeout: 2 * time.Second,
				Service:           fx.Config.Service,
			})
			if err != nil {
				t.Fatalf("collector sink: %v", err)
			}
			logger, err := loza.New(loza.Test().WithService(fx.Config.Service).WithSink(sink).WithAsync(false))
			if err != nil {
				t.Fatalf("new logger: %v", err)
			}
			ctx := logger.StartEvent(context.Background(), loza.Params{
				Service: fx.Params.Service,
				Event:   fx.Params.Event,
				Kind:    fx.Params.Kind,
			})
			_ = logger.Enrich(ctx, makeAttrs(fx.Attrs)...)
			_ = logger.Finish(ctx, fx.Finish.Outcome)
			if err := logger.Emit(ctx); err != nil {
				t.Fatalf("expected retry recovery to succeed, got %v", err)
			}
			mu.Lock()
			gotAttempts := attempts
			mu.Unlock()
			if gotAttempts != fx.Expected.Attempts {
				t.Fatalf("expected %d attempts, got %d", fx.Expected.Attempts, gotAttempts)
			}
		}
	})

	t.Run("behavioral_redaction", func(t *testing.T) {
		for _, path := range resolveManifestPaths(manifestDir, manifest.BehavioralRedaction) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			var fx struct {
				Config struct {
					Service string `json:"service"`
				} `json:"config"`
				Params struct {
					Service string `json:"service"`
					Event   string `json:"event"`
					Kind    string `json:"kind"`
				} `json:"params"`
				Attrs  map[string]any `json:"attrs"`
				Finish struct {
					Outcome string `json:"outcome"`
				} `json:"finish"`
				Expected struct {
					RedactedKeys  []string       `json:"redacted_keys"`
					RedactedValue string         `json:"redacted_value"`
					Preserved     map[string]any `json:"preserved"`
					NotContains   []string       `json:"not_contains"`
				} `json:"expected"`
			}
			if err := json.Unmarshal(raw, &fx); err != nil {
				t.Fatalf("unmarshal %s: %v", path, err)
			}
			sink, store := loza.MemorySink()
			logger, err := loza.New(loza.Test().WithService(fx.Config.Service).WithSink(sink).WithRedactor(loza.DefaultRedactor()).WithAsync(false))
			if err != nil {
				t.Fatalf("new logger: %v", err)
			}
			ctx := logger.StartEvent(context.Background(), loza.Params{
				Service: fx.Params.Service,
				Event:   fx.Params.Event,
				Kind:    fx.Params.Kind,
			})
			_ = logger.Enrich(ctx, makeAttrs(fx.Attrs)...)
			_ = logger.Finish(ctx, fx.Finish.Outcome)
			_ = logger.Emit(ctx)

			encoded := string(store.Raw()[0])
			for _, secret := range fx.Expected.NotContains {
				if strings.Contains(encoded, secret) {
					t.Fatalf("secret %q leaked into emitted payload: %s", secret, encoded)
				}
			}
			var payload map[string]any
			if err := json.Unmarshal(store.Raw()[0], &payload); err != nil {
				t.Fatalf("unmarshal emitted: %v", err)
			}
			for _, key := range fx.Expected.RedactedKeys {
				got, ok := lookupPayloadAttr(payload, key)
				if !ok || fmt.Sprint(got) != fx.Expected.RedactedValue {
					t.Fatalf("expected %q to be %q, got %v (present=%t)", key, fx.Expected.RedactedValue, got, ok)
				}
			}
			for key, want := range fx.Expected.Preserved {
				got, ok := lookupPayloadAttr(payload, key)
				if !ok || fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("expected preserved %q=%v, got %v (present=%t)", key, want, got, ok)
				}
			}
		}
	})

	t.Run("behavioral_context_propagation", func(t *testing.T) {
		for _, path := range resolveManifestPaths(manifestDir, manifest.BehavioralContextPropagate) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			var fx struct {
				Params struct {
					Service   string `json:"service"`
					Event     string `json:"event"`
					Kind      string `json:"kind"`
					Method    string `json:"method"`
					Path      string `json:"path"`
					TraceID   string `json:"trace_id"`
					SpanID    string `json:"span_id"`
					RequestID string `json:"request_id"`
				} `json:"params"`
				Attrs  map[string]any `json:"attrs"`
				Finish struct {
					Outcome string `json:"outcome"`
				} `json:"finish"`
				Expected struct {
					Present []string       `json:"present"`
					Equals  map[string]any `json:"equals"`
				} `json:"expected"`
			}
			if err := json.Unmarshal(raw, &fx); err != nil {
				t.Fatalf("unmarshal %s: %v", path, err)
			}
			sink, store := loza.MemorySink()
			logger, err := loza.New(loza.Test().WithService(fx.Params.Service).WithSink(sink).WithAsync(false))
			if err != nil {
				t.Fatalf("new logger: %v", err)
			}
			ctx := logger.StartEvent(context.Background(), loza.Params{
				Service:   fx.Params.Service,
				Event:     fx.Params.Event,
				Kind:      fx.Params.Kind,
				Method:    fx.Params.Method,
				Path:      fx.Params.Path,
				TraceID:   fx.Params.TraceID,
				SpanID:    fx.Params.SpanID,
				RequestID: fx.Params.RequestID,
			})
			_ = logger.Enrich(ctx, makeAttrs(fx.Attrs)...)
			_ = logger.Finish(ctx, fx.Finish.Outcome)
			_ = logger.Emit(ctx)

			var payload map[string]any
			if err := json.Unmarshal(store.Raw()[0], &payload); err != nil {
				t.Fatalf("unmarshal emitted: %v", err)
			}
			for _, fieldPath := range fx.Expected.Present {
				if _, ok := lookupDotPath(payload, fieldPath); !ok {
					t.Fatalf("missing expected field %q", fieldPath)
				}
			}
			for key, want := range fx.Expected.Equals {
				got, ok := lookupPayloadAttr(payload, key)
				if !ok || fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("expected %q=%v, got %v (present=%t)", key, want, got, ok)
				}
			}
		}
	})

	t.Run("behavioral_idempotency", func(t *testing.T) {
		for _, path := range resolveManifestPaths(manifestDir, manifest.BehavioralIdempotency) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			var fx struct {
				Params struct {
					Service string `json:"service"`
					Event   string `json:"event"`
					Kind    string `json:"kind"`
				} `json:"params"`
				Attrs  map[string]any `json:"attrs"`
				Finish struct {
					Outcome string `json:"outcome"`
				} `json:"finish"`
				DuplicateFinish struct {
					Outcome string `json:"outcome"`
				} `json:"duplicate_finish"`
				DuplicateEmit bool `json:"duplicate_emit"`
				Expected      struct {
					EmittedCount int            `json:"emitted_count"`
					Equals       map[string]any `json:"equals"`
				} `json:"expected"`
			}
			if err := json.Unmarshal(raw, &fx); err != nil {
				t.Fatalf("unmarshal %s: %v", path, err)
			}
			sink, store := loza.MemorySink()
			logger, err := loza.New(loza.Test().WithService(fx.Params.Service).WithSink(sink).WithAsync(false))
			if err != nil {
				t.Fatalf("new logger: %v", err)
			}
			ctx := logger.StartEvent(context.Background(), loza.Params{
				Service: fx.Params.Service,
				Event:   fx.Params.Event,
				Kind:    fx.Params.Kind,
			})
			_ = logger.Enrich(ctx, makeAttrs(fx.Attrs)...)
			_ = logger.Finish(ctx, fx.Finish.Outcome)
			_ = logger.Finish(ctx, fx.DuplicateFinish.Outcome)
			_ = logger.Emit(ctx)
			if fx.DuplicateEmit {
				_ = logger.Emit(ctx)
			}
			if store.Len() != fx.Expected.EmittedCount {
				t.Fatalf("expected %d emitted events, got %d", fx.Expected.EmittedCount, store.Len())
			}
			var payload map[string]any
			if err := json.Unmarshal(store.Raw()[0], &payload); err != nil {
				t.Fatalf("unmarshal emitted: %v", err)
			}
			for key, want := range fx.Expected.Equals {
				got, ok := lookupPayloadAttr(payload, key)
				if !ok || fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("expected %q=%v, got %v (present=%t)", key, want, got, ok)
				}
			}
		}
	})

	t.Run("behavioral_error_handling", func(t *testing.T) {
		for _, path := range resolveManifestPaths(manifestDir, manifest.BehavioralErrorHandling) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			var fx struct {
				Params struct {
					Service string `json:"service"`
					Event   string `json:"event"`
					Kind    string `json:"kind"`
				} `json:"params"`
				Attrs  map[string]any `json:"attrs"`
				Finish struct {
					Outcome          string `json:"outcome"`
					ErrorType        string `json:"error_type"`
					ErrorMessage     string `json:"error_message"`
					ErrorCode        string `json:"error_code"`
					ErrorRetriable   bool   `json:"error_retriable"`
					ErrorCause       string `json:"error_cause"`
					ErrorStackUnit   string `json:"error_stack_unit"`
					ErrorStackRepeat int    `json:"error_stack_repeat"`
				} `json:"finish"`
				Expected struct {
					Present              []string       `json:"present"`
					Absent               []string       `json:"absent"`
					Equals               map[string]any `json:"equals"`
					MaxStackLength       int            `json:"max_stack_length"`
					MaxStackBytes        int            `json:"max_stack_bytes"`
					ErrorMessageContains string         `json:"error_message_contains"`
				} `json:"expected"`
			}
			if err := json.Unmarshal(raw, &fx); err != nil {
				t.Fatalf("unmarshal %s: %v", path, err)
			}
			sink, store := loza.MemorySink()
			cfg := loza.Test().WithService(fx.Params.Service).WithSink(sink).WithAsync(false)
			if fx.Finish.ErrorStackRepeat > 0 {
				cfg = cfg.WithIncludeErrorStack(true)
			}
			logger, err := loza.New(cfg)
			if err != nil {
				t.Fatalf("new logger: %v", err)
			}
			ctx := logger.StartEvent(context.Background(), loza.Params{
				Service: fx.Params.Service,
				Event:   fx.Params.Event,
				Kind:    fx.Params.Kind,
			})
			_ = logger.Enrich(ctx, makeAttrs(fx.Attrs)...)
			finishErr := errors.New(fx.Finish.ErrorMessage)
			if fx.Finish.ErrorCode != "" || fx.Finish.ErrorRetriable || fx.Finish.ErrorCause != "" || fx.Finish.ErrorStackRepeat > 0 {
				var cause error
				if fx.Finish.ErrorCause != "" {
					cause = errors.New(fx.Finish.ErrorCause)
				}
				var stack string
				if fx.Finish.ErrorStackRepeat > 0 {
					unit := fx.Finish.ErrorStackUnit
					if unit == "" {
						unit = "frame\n"
					}
					stack = strings.Repeat(unit, fx.Finish.ErrorStackRepeat)
				}
				finishErr = &conformanceRichError{
					msg:       fx.Finish.ErrorMessage,
					code:      fx.Finish.ErrorCode,
					retriable: fx.Finish.ErrorRetriable,
					cause:     cause,
					stack:     stack,
				}
			}
			_ = logger.FinishError(ctx, finishErr)
			_ = logger.Emit(ctx)

			encoded := string(store.Raw()[0])
			var payload map[string]any
			if err := json.Unmarshal(store.Raw()[0], &payload); err != nil {
				t.Fatalf("unmarshal emitted: %v", err)
			}
			if !validateEventPayload(payload, strictSpec, true) {
				t.Fatalf("error event failed strict schema validation: %s", encoded)
			}
			for _, fieldPath := range fx.Expected.Present {
				if _, ok := lookupDotPath(payload, fieldPath); !ok {
					t.Fatalf("missing expected field %q in %s", fieldPath, encoded)
				}
			}
			for _, fieldPath := range fx.Expected.Absent {
				if v, ok := lookupDotPath(payload, fieldPath); ok {
					t.Fatalf("unexpected field %q=%v present in %s", fieldPath, v, encoded)
				}
			}
			for key, want := range fx.Expected.Equals {
				got, ok := lookupPayloadAttr(payload, key)
				if !ok || fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("expected %q=%v, got %v (present=%t)", key, want, got, ok)
				}
			}
			maxStackLimit := fx.Expected.MaxStackBytes
			if maxStackLimit == 0 {
				maxStackLimit = fx.Expected.MaxStackLength
			}
			if maxStackLimit > 0 {
				rawStack, ok := lookupDotPath(payload, "error.stack")
				if !ok {
					t.Fatalf("expected error.stack to be present in %s", encoded)
				}
				stackStr, ok := rawStack.(string)
				if !ok || len(stackStr) == 0 || len(stackStr) > maxStackLimit {
					t.Fatalf("expected error.stack UTF-8 byte length in (0, %d], got %d", maxStackLimit, len(stackStr))
				}
			}
			if !strings.Contains(encoded, fx.Expected.ErrorMessageContains) {
				t.Fatalf("expected error message %q in %s", fx.Expected.ErrorMessageContains, encoded)
			}
		}
	})

	t.Run("behavioral_config_precedence", func(t *testing.T) {
		for _, path := range resolveManifestPaths(manifestDir, manifest.BehavioralConfigPrecedence) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			var fx struct {
				Env    map[string]string `json:"env"`
				Config struct {
					Service     string `json:"service"`
					Environment string `json:"environment"`
				} `json:"config"`
				Params struct {
					Event string `json:"event"`
					Kind  string `json:"kind"`
				} `json:"params"`
				Attrs  map[string]any `json:"attrs"`
				Finish struct {
					Outcome string `json:"outcome"`
				} `json:"finish"`
				Expected struct {
					Equals map[string]any `json:"equals"`
				} `json:"expected"`
			}
			if err := json.Unmarshal(raw, &fx); err != nil {
				t.Fatalf("unmarshal %s: %v", path, err)
			}
			for k, v := range fx.Env {
				t.Setenv(k, v)
			}
			sink, store := loza.MemorySink()
			cfg := loza.LoadFromEnv(loza.Test()).
				WithService(fx.Config.Service).
				WithEnvironment(fx.Config.Environment).
				WithSink(sink).
				WithAsync(false)
			logger, err := loza.New(cfg)
			if err != nil {
				t.Fatalf("new logger: %v", err)
			}
			ctx := logger.StartEvent(context.Background(), loza.Params{
				Event: fx.Params.Event,
				Kind:  fx.Params.Kind,
			})
			_ = logger.Enrich(ctx, makeAttrs(fx.Attrs)...)
			_ = logger.Finish(ctx, fx.Finish.Outcome)
			_ = logger.Emit(ctx)

			var payload map[string]any
			if err := json.Unmarshal(store.Raw()[0], &payload); err != nil {
				t.Fatalf("unmarshal emitted: %v", err)
			}
			for key, want := range fx.Expected.Equals {
				got, ok := lookupPayloadAttr(payload, key)
				if !ok || fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("expected %q=%v, got %v (present=%t)", key, want, got, ok)
				}
			}
		}
	})

	t.Run("behavioral_flush_shutdown", func(t *testing.T) {
		for _, path := range resolveManifestPaths(manifestDir, manifest.BehavioralFlushShutdown) {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			var fx struct {
				Config struct {
					Service string `json:"service"`
				} `json:"config"`
				Events []struct {
					Params struct {
						Service string `json:"service"`
						Event   string `json:"event"`
						Kind    string `json:"kind"`
					} `json:"params"`
					Attrs  map[string]any `json:"attrs"`
					Finish struct {
						Outcome string `json:"outcome"`
					} `json:"finish"`
				} `json:"events"`
				Actions  []string `json:"actions"`
				Expected struct {
					EmittedCount int      `json:"emitted_count"`
					EventNames   []string `json:"event_names"`
				} `json:"expected"`
			}
			if err := json.Unmarshal(raw, &fx); err != nil {
				t.Fatalf("unmarshal %s: %v", path, err)
			}
			sink, store := loza.MemorySink()
			logger, err := loza.New(loza.Test().WithService(fx.Config.Service).WithSink(sink).WithAsync(false))
			if err != nil {
				t.Fatalf("new logger: %v", err)
			}
			for _, item := range fx.Events {
				ctx := logger.StartEvent(context.Background(), loza.Params{
					Service: item.Params.Service,
					Event:   item.Params.Event,
					Kind:    item.Params.Kind,
				})
				_ = logger.Enrich(ctx, makeAttrs(item.Attrs)...)
				_ = logger.Finish(ctx, item.Finish.Outcome)
				_ = logger.Emit(ctx)
			}
			for _, action := range fx.Actions {
				switch action {
				case "flush":
					if err := logger.Flush(context.Background()); err != nil {
						t.Fatalf("flush: %v", err)
					}
				case "shutdown":
					if err := logger.Shutdown(context.Background()); err != nil {
						t.Fatalf("shutdown: %v", err)
					}
				}
			}
			if store.Len() != fx.Expected.EmittedCount {
				t.Fatalf("expected %d emitted events, got %d", fx.Expected.EmittedCount, store.Len())
			}
			raws := store.Raw()
			for i, want := range fx.Expected.EventNames {
				var ev map[string]any
				if err := json.Unmarshal(raws[i], &ev); err != nil {
					t.Fatalf("unmarshal event[%d]: %v", i, err)
				}
				if fmt.Sprint(ev["event"]) != want {
					t.Fatalf("event[%d]: expected %q, got %v", i, want, ev["event"])
				}
			}
		}
	})
}

// TestFixtureMismatchDetectsWrongPayload is the regression test for the
// conformance runner: it proves the payload checker rejects a wrong event,
// outcome or attribute instead of silently passing.
func TestFixtureMismatchDetectsWrongPayload(t *testing.T) {
	fx := fixture{
		Event:   "checkout.request",
		Outcome: "success",
		Attrs:   map[string]string{"tenant.id": "t-1"},
	}
	matching := &loza.Event{
		Event:   fx.Event,
		Outcome: fx.Outcome,
		Attrs:   []loza.Attr{loza.String("tenant.id", "t-1")},
	}
	if mismatch := fixtureMismatch(matching, fx); mismatch != "" {
		t.Fatalf("matching payload reported mismatch: %s", mismatch)
	}

	cases := []struct {
		name string
		ev   *loza.Event
	}{
		{"nil event", nil},
		{"wrong event", &loza.Event{Event: "other.event", Outcome: fx.Outcome, Attrs: matching.Attrs}},
		{"wrong outcome", &loza.Event{Event: fx.Event, Outcome: "error", Attrs: matching.Attrs}},
		{"wrong attr value", &loza.Event{Event: fx.Event, Outcome: fx.Outcome, Attrs: []loza.Attr{loza.String("tenant.id", "t-2")}}},
		{"missing attr", &loza.Event{Event: fx.Event, Outcome: fx.Outcome}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if mismatch := fixtureMismatch(tc.ev, fx); mismatch == "" {
				t.Fatalf("expected mismatch for %s", tc.name)
			}
		})
	}
}

type conformanceRichError struct {
	msg       string
	code      string
	retriable bool
	cause     error
	stack     string
}

func (e *conformanceRichError) Error() string      { return e.msg }
func (e *conformanceRichError) Code() string       { return e.code }
func (e *conformanceRichError) Retriable() bool    { return e.retriable }
func (e *conformanceRichError) StackTrace() string { return e.stack }
func (e *conformanceRichError) Unwrap() error      { return e.cause }
