package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/astraive/loza/sdks/go/src/core"
)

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

	// 1. Identical HTTP + timing fixture
	httpSink := &memorySink{}
	httpLogger, err := core.New(devCfg(httpSink))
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
	})
	_ = httpLogger.Checkpoint(ctx, "validated", core.String("step_tag", "ok"))
	proc, _ := httpLogger.StartProcess(ctx, "db_query")
	_ = proc.Finish(core.Int("status_code", 200), core.String("table", "orders"))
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

	out := map[string]any{
		"defaults": map[string]any{
			"max_event_bytes":       defCfg.Security.MaxEventBytes,
			"max_field_bytes":       defCfg.Security.MaxFieldBytes,
			"max_attrs_depth":       defCfg.Security.MaxAttrsDepth,
			"drop_oversized_events": defCfg.Security.DropOversizedEvents,
		},
		"http_timing_raw":      httpRaw,
		"field_truncation_raw": truncRaw,
		"depth_cap_raw":        depthRaw,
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
