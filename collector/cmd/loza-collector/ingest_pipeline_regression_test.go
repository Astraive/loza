package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	publichttp "github.com/astraive/loza/collector/server/http"
	"golang.org/x/time/rate"
)

func TestEnforcePayloadLimitsSinglePassPrecedenceAndMessages(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.maxAttrCount = 3
	cfg.maxAttrDepth = 3
	cfg.maxStringLength = 5
	state := &collectorState{cfg: cfg}

	t.Run("attr_count_exceeded takes precedence over depth and string length", func(t *testing.T) {
		payload := map[string]any{
			"a": "toolongstring",
			"b": map[string]any{
				"c": map[string]any{
					"d": "also_too_long",
				},
			},
		}
		gerr := state.enforcePayloadLimits(payload)
		if gerr == nil || gerr.Code != "attr_count_exceeded" {
			t.Fatalf("expected attr_count_exceeded, got %+v", gerr)
		}
		if !strings.Contains(gerr.Message, "(4 > 3)") {
			t.Fatalf("expected exact field count in message, got %q", gerr.Message)
		}
	})

	t.Run("attr_depth_exceeded takes precedence over string length", func(t *testing.T) {
		payload := map[string]any{
			"a": map[string]any{
				"b": map[string]any{
					"c": "toolongstring",
				},
			},
		}
		gerr := state.enforcePayloadLimits(payload)
		if gerr == nil || gerr.Code != "attr_depth_exceeded" {
			t.Fatalf("expected attr_depth_exceeded, got %+v", gerr)
		}
		if !strings.Contains(gerr.Message, "(4 > 3)") {
			t.Fatalf("expected exact depth in message, got %q", gerr.Message)
		}
	})

	t.Run("string_too_long formats nested object and array path", func(t *testing.T) {
		payload := map[string]any{
			"items": []any{
				map[string]any{"note": "ok"},
				map[string]any{"note": "exceeds"},
			},
		}
		cfgLocal := testCollectorConfig()
		cfgLocal.maxAttrCount = 20
		cfgLocal.maxAttrDepth = 10
		cfgLocal.maxStringLength = 5
		localState := &collectorState{cfg: cfgLocal}

		gerr := localState.enforcePayloadLimits(payload)
		if gerr == nil || gerr.Code != "string_too_long" {
			t.Fatalf("expected string_too_long, got %+v", gerr)
		}
		if !strings.Contains(gerr.Message, "field items[1].note exceeds max_string_length (7 > 5)") {
			t.Fatalf("unexpected string_too_long message: %q", gerr.Message)
		}
	})
}

func TestValidateEventContractDoesNotDeleteEventTypeBeforePayloadLimits(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.maxAttrCount = 4
	sink := &fakeSink{}
	state := &collectorState{
		cfg:         cfg,
		ingestSink:  sink,
		rateLimiter: rate.NewLimiter(rate.Inf, 1),
	}
	state.ready.Store(true)

	// 5 top-level fields including both "event" and "event_type". If
	// validateEventContract deleted "event_type" from the shared map before
	// enforcePayloadLimits ran, the count would drop to 4 and erroneously pass.
	body := `{"schema_version":"v1","event_version":"v1","event_id":"evt-1","event":"order.created","event_type":"order.alias"}`
	req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	state.handleIngest(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 when attr count exceeds limit before alias removal, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "attr_count_exceeded") {
		t.Fatalf("expected attr_count_exceeded in response, got %s", rec.Body.String())
	}
}

func TestApplyCollectorRedactionFallbackForLiteralConfig(t *testing.T) {
	// Construct a collectorConfig literal without normalizedPrivacyBlocklist.
	cfg := collectorConfig{
		privacyMode:        "warn",
		collectorRedaction: true,
		privacyBlocklist:   []string{"Set-Cookie", "user.secret"},
		processorRegistry:  []string{"redact"},
	}
	state := &collectorState{cfg: cfg}
	payload := map[string]any{
		"set_cookie":  "abc",
		"user_secret": "xyz",
		"safe":        "ok",
	}
	if !state.applyCollectorRedaction(payload) {
		t.Fatalf("expected redaction to modify payload")
	}
	if payload["set_cookie"] != "[REDACTED]" || payload["user_secret"] != "[REDACTED]" || payload["safe"] != "ok" {
		t.Fatalf("unexpected redacted payload: %#v", payload)
	}
}

func TestIngestPipelineRegressionAcrossModes(t *testing.T) {
	t.Run("default direct mode preserves unmodified bytes, alias normalization, redaction, and dedupe", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.dedupeEnabled = true
		cfg.dedupeKey = "event_id"
		sink := &fakeSink{}
		state := &collectorState{
			cfg:         cfg,
			ingestSink:  sink,
			rateLimiter: rate.NewLimiter(rate.Inf, 1),
		}
		state.ready.Store(true)

		// Event 0: unmodified with non-canonical formatting (should skip json.Marshal).
		// Event 1: duplicate of Event 0.
		// Event 2: uses event_type alias + sensitive password field.
		unmodified := `{ "z": 1, "schema_version": "v1", "event_version": "v1", "event_id": "evt-1", "event": "ok" }`
		body := `{"api_version":"v1","events":[` +
			unmodified + `,` +
			`{"schema_version":"v1","event_version":"v1","event_id":"evt-1","event":"ok"},` +
			`{"schema_version":"v1","event_version":"v1","event_id":"evt-2","event_type":"alias.event","password":"supersecret"}` +
			`]}`
		req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		state.handleIngest(rec, req)

		if rec.Code != http.StatusAccepted {
			t.Fatalf("expected 202, got %d: %s", rec.Code, rec.Body.String())
		}
		if len(sink.events) != 2 {
			t.Fatalf("expected 2 delivered events (1 deduped), got %d", len(sink.events))
		}
		if string(sink.events[0]) != unmodified {
			t.Fatalf("expected unmodified event bytes to be preserved:\ngot:  %q\nwant: %q", sink.events[0], unmodified)
		}
		var ev2 map[string]any
		if err := json.Unmarshal(sink.events[1], &ev2); err != nil {
			t.Fatalf("unmarshal event 2: %v", err)
		}
		if ev2["event"] != "alias.event" {
			t.Fatalf("expected alias normalization, got %#v", ev2["event"])
		}
		if _, hasAlias := ev2["event_type"]; hasAlias {
			t.Fatalf("expected event_type to be removed")
		}
		if ev2["password"] != "[REDACTED]" {
			t.Fatalf("expected password to be redacted, got %#v", ev2["password"])
		}
	})

	t.Run("canonical route stamps ownership and rejects conflicts", func(t *testing.T) {
		cfg := testCollectorConfig()
		sink := &fakeSink{}
		state := &collectorState{
			cfg:         cfg,
			ingestSink:  sink,
			rateLimiter: rate.NewLimiter(rate.Inf, 1),
		}
		state.ready.Store(true)

		body := `{"api_version":"v1","events":[` +
			`{"schema_version":"v1","event_version":"v1","event_id":"evt-ok","event":"a"},` +
			`{"schema_version":"v1","event_version":"v1","event_id":"evt-bad","event":"b","collector":"other"}` +
			`]}`
		req := httptest.NewRequest(http.MethodPost, "/collectors/payments/events", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.SetPathValue("collector", "payments")
		req = req.WithContext(publichttp.WithAuthorizedCollector(req.Context(), "payments", "prod"))
		rec := httptest.NewRecorder()
		state.handleIngest(rec, req)

		if rec.Code != http.StatusMultiStatus {
			t.Fatalf("expected 207, got %d: %s", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "ownership_conflict") {
			t.Fatalf("expected ownership_conflict in response, got %s", rec.Body.String())
		}
		if len(sink.events) != 1 {
			t.Fatalf("expected 1 delivered event, got %d", len(sink.events))
		}
		var delivered map[string]any
		if err := json.Unmarshal(sink.events[0], &delivered); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if delivered["collector"] != "payments" || delivered["environment"] != "prod" {
			t.Fatalf("expected stamped ownership, got %#v", delivered)
		}
	})

	t.Run("spool mode deduplicates and writes post-governance event", func(t *testing.T) {
		dir := t.TempDir()
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "spool"
		cfg.spoolDir = dir
		cfg.spoolFile = "spool.ndjson"
		cfg.dedupeEnabled = true
		cfg.dedupeKey = "event_id"
		state := &collectorState{
			cfg:         cfg,
			ingestSink:  &fakeSink{},
			rateLimiter: rate.NewLimiter(rate.Inf, 1),
		}
		state.ready.Store(true)
		state.sinkHealthy.Store(true)
		state.spoolHealthy.Store(true)
		state.diskHealthy.Store(true)
		if err := state.initReliability(); err != nil {
			t.Fatalf("initReliability: %v", err)
		}
		defer state.closeReliability()

		body := `[{"schema_version":"v1","event_version":"v1","event_id":"sp-1","event_type":"sp.evt"},{"schema_version":"v1","event_version":"v1","event_id":"sp-1","event_type":"sp.evt"}]`
		req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		state.handleIngest(rec, req)

		if rec.Code != http.StatusAccepted {
			t.Fatalf("expected 202, got %d: %s", rec.Code, rec.Body.String())
		}
		if state.metrics.eventsDeduped.Load() != 1 {
			t.Fatalf("expected 1 deduped event in spool mode, got %d", state.metrics.eventsDeduped.Load())
		}
	})

	t.Run("strict schema mode enforces contract and rejects unknown fields", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.schemaMode = "enforce"
		sink := &fakeSink{}
		state := &collectorState{
			cfg:         cfg,
			ingestSink:  sink,
			rateLimiter: rate.NewLimiter(rate.Inf, 1),
		}
		state.ready.Store(true)

		validEvent := `{"schema_version":"v1","event_version":"v1","event_id":"st-1","timestamp":"2026-12-11T12:00:00Z","service":"api","event":"req.ok","kind":"http"}`
		invalidEvent := `{"schema_version":"v1","event_version":"v1","event_id":"st-2","timestamp":"2026-12-11T12:00:00Z","service":"api","event":"req.bad","kind":"http","unknown_field":"nope"}`
		resp, err := state.handleIngestBatch(context.Background(), [][]byte{[]byte(validEvent), []byte(invalidEvent)})
		if err != nil {
			t.Fatalf("handleIngestBatch: %v", err)
		}
		if resp.Accepted != 1 {
			t.Fatalf("expected 1 accepted event in strict mode, got %d", resp.Accepted)
		}
		if resp.Invalid != 1 {
			t.Fatalf("expected 1 invalid event in strict mode, got %d", resp.Invalid)
		}
		if len(sink.events) != 1 {
			t.Fatalf("expected 1 delivered event, got %d", len(sink.events))
		}
	})

	t.Run("tail subscriber receives post-governance bytes isolated from processor mutations", func(t *testing.T) {
		cfg := testCollectorConfig()
		cfg.collectorRedaction = false
		cfg.secretScan = false
		// Processor-level schema defaulting will add schema_version/event_version
		// inside ProcessParsed, while collector governance only normalizes event_type.
		sink := &fakeSink{}
		state := &collectorState{
			cfg:         cfg,
			ingestSink:  sink,
			rateLimiter: rate.NewLimiter(rate.Inf, 1),
		}
		state.ready.Store(true)

		tailCh := make(chan []byte, 4)
		state.addTailSubscriber(tailCh)
		defer state.removeTailSubscriber(tailCh)

		req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(`{"event_id":"tail-1","event_type":"tail.evt"}`))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		state.handleIngest(rec, req)

		if rec.Code != http.StatusAccepted {
			t.Fatalf("expected 202, got %d: %s", rec.Code, rec.Body.String())
		}
		select {
		case tailRaw := <-tailCh:
			var tailPayload map[string]any
			if err := json.Unmarshal(tailRaw, &tailPayload); err != nil {
				t.Fatalf("unmarshal tail event: %v", err)
			}
			if tailPayload["event"] != "tail.evt" {
				t.Fatalf("expected post-governance alias normalization in tail event, got %#v", tailPayload)
			}
			if _, hasSchemaVer := tailPayload["schema_version"]; hasSchemaVer {
				t.Fatalf("expected tail event to be isolated from processor schema_version mutation, got %#v", tailPayload)
			}
		default:
			t.Fatalf("expected tail subscriber to receive event")
		}
	})
}
