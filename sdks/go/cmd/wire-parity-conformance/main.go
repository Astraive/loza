package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"

	"github.com/astraive/loza/sdks/go/src/core"
)

type retriableErr struct {
	msg       string
	retriable bool
}

func (e retriableErr) Error() string   { return e.msg }
func (e retriableErr) Retriable() bool { return e.retriable }

type floatPayloadStruct struct {
	Bad float64 `json:"bad"`
	OK  float64 `json:"ok"`
}

type memorySink struct {
	events []string
}

func (m *memorySink) Name() string { return "memory" }
func (m *memorySink) WriteEvent(_ context.Context, encoded []byte, _ *core.Event) error {
	m.events = append(m.events, strings.TrimSpace(string(encoded)))
	return nil
}
func (m *memorySink) Flush(_ context.Context) error { return nil }
func (m *memorySink) Close(_ context.Context) error { return nil }

func buildDeepMap(levels int) map[string]any {
	var cur any = "leaf"
	for i := levels; i >= 2; i-- {
		cur = map[string]any{fmt.Sprintf("l%d", i): cur}
	}
	return cur.(map[string]any)
}

func devCfg(sink core.Sink) core.Config {
	cfg := core.Dev()
	cfg.Service = "parity-svc"
	cfg.Sink = sink
	cfg.Sinks = nil
	cfg.Encoder = core.JSONEncoder()
	return cfg
}

func main() {
	defCfg := core.Dev()

	// 1. Identical HTTP + timing + canonical fields fixture
	httpSink := &memorySink{}
	httpCfg := devCfg(httpSink).WithVersion("2.1.0").WithRelease("rel-2026-04-12")
	httpLogger, err := core.New(httpCfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "new http logger: %v\n", err)
		os.Exit(1)
	}
	defer httpLogger.Close()

	ctx := httpLogger.StartEvent(context.Background(), core.Params{
		Event:      "http.request",
		Kind:       "http",
		Method:     "POST",
		Path:       "/v1/orders",
		Route:      "/v1/orders/:id",
		StatusCode: 201,
		TraceID:    "0123456789abcdef0123456789abcdef",
		SpanID:     "abcdef0123456789",
		ParentID:   "1122334455667788",
	})
	_ = httpLogger.Checkpoint(ctx, "validated", core.String("step_tag", "ok"))
	proc, _ := httpLogger.StartProcess(ctx, "db_query")
	_ = proc.Finish(core.Int("status_code", 200), core.String("table", "orders"))
	procErr, _ := httpLogger.StartProcess(ctx, "payment_charge")
	_ = procErr.FinishError(errors.New("card declined"), 0, core.String("provider", "stripe"))
	tmr, _ := httpLogger.StartTimer(ctx, "serialize")
	_ = tmr.Stop(core.String("format", "json"))
	grp, _ := httpLogger.StartGroup(ctx, "checkout")
	_ = grp.Finish(core.String("stage", "final"))
	_ = httpLogger.Finish(ctx, "success")
	if err := httpLogger.Emit(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "emit http event: %v\n", err)
		os.Exit(1)
	}
	httpRaw := ""
	if len(httpSink.events) > 0 {
		httpRaw = httpSink.events[0]
	}

	// 1b. Notice level
	noticeSink := &memorySink{}
	noticeLogger, _ := core.New(devCfg(noticeSink))
	defer noticeLogger.Close()
	noticeCtx := noticeLogger.StartEvent(context.Background(), core.Params{
		Event: "notice.check",
		Level: core.LevelNotice,
	})
	_ = noticeLogger.Finish(noticeCtx, "success")
	_ = noticeLogger.Emit(noticeCtx)
	noticeRaw := ""
	if len(noticeSink.events) > 0 {
		noticeRaw = noticeSink.events[0]
	}

	// 1c. Tri-state error.retriable
	retriableSink := &memorySink{}
	retriableLogger, _ := core.New(devCfg(retriableSink))
	defer retriableLogger.Close()

	eUnset := retriableLogger.StartEvent(context.Background(), core.Params{Event: "err.unset"})
	_ = retriableLogger.FinishError(eUnset, errors.New("unset"))
	_ = retriableLogger.Emit(eUnset)

	eTrue := retriableLogger.StartEvent(context.Background(), core.Params{Event: "err.true"})
	_ = retriableLogger.FinishError(eTrue, retriableErr{msg: "retry", retriable: true})
	_ = retriableLogger.Emit(eTrue)

	eFalse := retriableLogger.StartEvent(context.Background(), core.Params{Event: "err.false"})
	_ = retriableLogger.FinishError(eFalse, retriableErr{msg: "noretry", retriable: false})
	_ = retriableLogger.Emit(eFalse)

	errUnsetRaw, errTrueRaw, errFalseRaw := "", "", ""
	if len(retriableSink.events) >= 3 {
		errUnsetRaw = retriableSink.events[0]
		errTrueRaw = retriableSink.events[1]
		errFalseRaw = retriableSink.events[2]
	}

	// 2. Field truncation (> 4096 bytes)
	truncSink := &memorySink{}
	truncLogger, err := core.New(devCfg(truncSink))
	if err != nil {
		fmt.Fprintf(os.Stderr, "new trunc logger: %v\n", err)
		os.Exit(1)
	}
	defer truncLogger.Close()

	truncCtx := truncLogger.StartEvent(context.Background(), core.Params{Event: "field.trunc"})
	_ = truncLogger.Enrich(truncCtx, core.String("big_field", strings.Repeat("a", 5000)))
	_ = truncLogger.Finish(truncCtx, "success")
	_ = truncLogger.Emit(truncCtx)
	truncRaw := ""
	if len(truncSink.events) > 0 {
		truncRaw = truncSink.events[0]
	}

	// 3. Depth cap (12 levels -> <= 8)
	depthSink := &memorySink{}
	depthLogger, err := core.New(devCfg(depthSink))
	if err != nil {
		fmt.Fprintf(os.Stderr, "new depth logger: %v\n", err)
		os.Exit(1)
	}
	defer depthLogger.Close()

	depthCtx := depthLogger.StartEvent(context.Background(), core.Params{Event: "depth.cap"})
	_ = depthLogger.Enrich(depthCtx, core.Any("deep", buildDeepMap(12)))
	_ = depthLogger.Finish(depthCtx, "success")
	_ = depthLogger.Emit(depthCtx)
	depthRaw := ""
	if len(depthSink.events) > 0 {
		depthRaw = depthSink.events[0]
	}

	// 4. Oversized event with default DropOversizedEvents=true
	dropSink := &memorySink{}
	dropLogger, err := core.New(devCfg(dropSink))
	if err != nil {
		fmt.Fprintf(os.Stderr, "new drop logger: %v\n", err)
		os.Exit(1)
	}
	defer dropLogger.Close()

	dropCtx := dropLogger.StartEvent(context.Background(), core.Params{Event: "oversized.drop"})
	for i := 0; i < 25; i++ {
		_ = dropLogger.Enrich(dropCtx, core.String(fmt.Sprintf("k%d", i), strings.Repeat("x", 4000)))
	}
	_ = dropLogger.Finish(dropCtx, "success")
	dropErr := dropLogger.Emit(dropCtx) != nil

	// 5. Oversized event with DropOversizedEvents=false and Strict=true
	noDropSink := &memorySink{}
	noDropCfg := devCfg(noDropSink)
	noDropCfg.Strict = true
	noDropCfg.Security.DropOversizedEvents = false
	noDropLogger, err := core.New(noDropCfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "new nodrop logger: %v\n", err)
		os.Exit(1)
	}
	defer noDropLogger.Close()

	noDropCtx := noDropLogger.StartEvent(context.Background(), core.Params{Event: "oversized.nodrop"})
	for i := 0; i < 25; i++ {
		_ = noDropLogger.Enrich(noDropCtx, core.String(fmt.Sprintf("k%d", i), strings.Repeat("x", 4000)))
	}
	_ = noDropLogger.Finish(noDropCtx, "success")
	noDropErr := noDropLogger.Emit(noDropCtx) != nil

	// 6. Non-finite floats scrubbed to null in both JSONEventEncoder and DefaultSchema
	emitNonFinite := func(useSchema bool) string {
		sink := &memorySink{}
		cfg := devCfg(sink)
		if useSchema {
			cfg.Encoder = nil
			cfg.Schema = core.DefaultSchema()
		}
		l, _ := core.New(cfg)
		defer l.Close()
		c := l.StartEvent(context.Background(), core.Params{Event: "float.scrub"})
		_ = l.Enrich(c,
			core.Float64("nan_val", math.NaN()),
			core.Float64("inf_val", math.Inf(1)),
			core.Float64("ninf_val", math.Inf(-1)),
			core.Any("nested_map", map[string]any{"bad": math.NaN(), "ok": 1.5}),
			core.Any("nested_slice", []any{math.Inf(1), 2.5, math.Inf(-1)}),
			core.Any("nested_struct", floatPayloadStruct{Bad: math.NaN(), OK: 3.5}),
		)
		_ = l.Finish(c, "success")
		_ = l.Emit(c)
		if len(sink.events) > 0 {
			return sink.events[0]
		}
		return ""
	}
	goNonFiniteJSONRaw := emitNonFinite(false)
	goNonFiniteSchemaRaw := emitNonFinite(true)

	// 7. Strict ValidateEventBytes rejects schema violations
	strictInvalidPayloads := []string{
		`{"schema_version":"v99","event_version":"v1","event_id":"01950000-0000-7000-8000-000000000001","request_id":"req-1","timestamp":"2026-04-12T10:00:00.000Z","service":"svc","event":"x","kind":"event","level":"info"}`,
		`{"schema_version":"v1","event_version":"v1","event_id":"01950000-0000-7000-8000-000000000001","request_id":"req-1","timestamp":"2026-04-12T10:00:00.000Z","service":"svc","event":"x","kind":"bogus_kind","level":"info"}`,
		`{"schema_version":"v1","event_version":"v1","event_id":"01950000-0000-7000-8000-000000000001","request_id":"req-1","timestamp":"2026-04-12T10:00:00.000Z","service":"svc","event":"x","kind":"event","level":"bogus_level"}`,
		`{"schema_version":"v1","event_version":"v1","event_id":"01950000-0000-7000-8000-000000000001","request_id":"req-1","timestamp":"2026-04-12T10:00:00.000Z","service":"svc","event":"x","kind":"event","level":"info","unknown_field":"nope"}`,
	}
	strictValidationOK := true
	for _, raw := range strictInvalidPayloads {
		if err := core.ValidateEventBytes([]byte(raw), true); err == nil {
			strictValidationOK = false
		}
	}

	out := map[string]any{
		"defaults": map[string]any{
			"max_event_bytes":       defCfg.Security.MaxEventBytes,
			"max_field_bytes":       defCfg.Security.MaxFieldBytes,
			"max_attrs_depth":       defCfg.Security.MaxAttrsDepth,
			"drop_oversized_events": defCfg.Security.DropOversizedEvents,
		},
		"http_timing_raw": httpRaw,
		"notice_raw":      noticeRaw,
		"retriable_raw": map[string]any{
			"unset": errUnsetRaw,
			"true":  errTrueRaw,
			"false": errFalseRaw,
		},
		"field_truncation_raw":     truncRaw,
		"depth_cap_raw":            depthRaw,
		"go_non_finite_json_raw":   goNonFiniteJSONRaw,
		"go_non_finite_schema_raw": goNonFiniteSchemaRaw,
		"go_strict_validation_ok":  strictValidationOK,
		"oversized_drop": map[string]any{
			"emitted_count":  len(dropSink.events),
			"returned_error": dropErr,
		},
		"oversized_no_drop": map[string]any{
			"emitted_count":  len(noDropSink.events),
			"returned_error": noDropErr,
		},
	}
	b, err := json.Marshal(out)
	if err != nil {
		fmt.Fprintf(os.Stderr, "marshal output: %v\n", err)
		os.Exit(1)
	}
	fmt.Println(string(b))
}
