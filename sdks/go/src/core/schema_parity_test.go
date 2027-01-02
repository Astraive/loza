package core

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"testing"
)

type parityRetriableErr struct {
	msg       string
	retriable bool
}

func (e *parityRetriableErr) Error() string   { return e.msg }
func (e *parityRetriableErr) Retriable() bool { return e.retriable }

type nonFiniteMetricStruct struct {
	BadNaN  float64 `json:"bad_nan"`
	BadInf  float64 `json:"bad_inf"`
	BadNInf float32 `json:"bad_ninf"`
	Good    float64 `json:"good"`
}

func TestGoEncodersSanitizeNonFiniteFloatsInNestedStructures(t *testing.T) {
	newEv := func() *Event {
		cfg := Dev().WithService("float-svc")
		ev := buildEvent(Params{Event: "float.test"}, &cfg)
		_ = ev.AddAttrs([]Attr{
			Any("float_slice", []float64{math.NaN(), math.Inf(1), math.Inf(-1), 2.5}),
			Any("float_map", map[string]float64{"nan": math.NaN(), "inf": math.Inf(1), "ok": 1.25}),
			Any("metric_struct", nonFiniteMetricStruct{
				BadNaN:  math.NaN(),
				BadInf:  math.Inf(1),
				BadNInf: float32(math.Inf(-1)),
				Good:    3.5,
			}),
			Float64("direct_nan", math.NaN()),
		})
		_ = ev.finish(cfg.Clock.Now(), "success", nil)
		return ev
	}

	verifyPayload := func(t *testing.T, name string, raw []byte) {
		t.Helper()
		var payload map[string]any
		if err := json.Unmarshal(raw, &payload); err != nil {
			t.Fatalf("%s produced invalid JSON: %v\nraw: %s", name, err, string(raw))
		}
		attrs, ok := payload["attrs"].(map[string]any)
		if !ok {
			t.Fatalf("%s missing attrs object: %#v", name, payload)
		}
		if attrs["direct_nan"] != nil {
			t.Fatalf("%s direct_nan = %#v, want nil", name, attrs["direct_nan"])
		}
		sliceVal, ok := attrs["float_slice"].([]any)
		if !ok || len(sliceVal) != 4 || sliceVal[0] != nil || sliceVal[1] != nil || sliceVal[2] != nil || sliceVal[3] != 2.5 {
			t.Fatalf("%s float_slice = %#v, want [nil nil nil 2.5]", name, attrs["float_slice"])
		}
		mapVal, ok := attrs["float_map"].(map[string]any)
		if !ok || mapVal["nan"] != nil || mapVal["inf"] != nil || mapVal["ok"] != 1.25 {
			t.Fatalf("%s float_map = %#v, want nan=nil inf=nil ok=1.25", name, attrs["float_map"])
		}
		structVal, ok := attrs["metric_struct"].(map[string]any)
		if !ok || structVal["bad_nan"] != nil || structVal["bad_inf"] != nil || structVal["bad_ninf"] != nil || structVal["good"] != 3.5 {
			t.Fatalf("%s metric_struct = %#v, want bad_*=nil good=3.5", name, attrs["metric_struct"])
		}
	}

	encBytes, err := JSONEncoder().EncodeEvent(nil, newEv())
	if err != nil {
		t.Fatalf("JSONEncoder.EncodeEvent failed: %v", err)
	}
	verifyPayload(t, "JSONEventEncoder", encBytes)

	schemaBytes, err := DefaultSchema().Encode(newEventView(newEv()))
	if err != nil {
		t.Fatalf("DefaultSchema.Encode failed: %v", err)
	}
	verifyPayload(t, "DefaultSchema", schemaBytes)
}

func TestGoWithReleaseDecoupledFromWithVersionAndCanonicalFields(t *testing.T) {
	cfg := ApplyConfig(
		Dev(),
		WithService("orders"),
		WithVersion("1.2.3"),
		WithRelease("2027.01.02-rc1"),
	)
	if cfg.Version != "1.2.3" || cfg.Release != "2027.01.02-rc1" {
		t.Fatalf("expected decoupled version/release, got version=%q release=%q", cfg.Version, cfg.Release)
	}

	ev := buildEvent(Params{
		Event:    "order.create",
		ParentID: "b7ad6b7169203331",
	}, &cfg)
	proc, err := ev.StartProcess("db_write")
	if err != nil {
		t.Fatalf("StartProcess: %v", err)
	}
	_ = proc.FinishError(errors.New("deadlock"), 500, String("table", "orders"))
	_ = ev.finish(cfg.Clock.Now(), "success", nil)

	check := func(t *testing.T, label string, raw []byte) {
		t.Helper()
		var payload map[string]any
		if err := json.Unmarshal(raw, &payload); err != nil {
			t.Fatalf("%s invalid JSON: %v", label, err)
		}
		if payload["version"] != "1.2.3" {
			t.Fatalf("%s version = %v, want 1.2.3", label, payload["version"])
		}
		if payload["release"] != "2027.01.02-rc1" {
			t.Fatalf("%s release = %v, want 2027.01.02-rc1", label, payload["release"])
		}
		if payload["parent_span_id"] != "b7ad6b7169203331" {
			t.Fatalf("%s parent_span_id = %v, want b7ad6b7169203331", label, payload["parent_span_id"])
		}
		if _, hasLegacy := payload["parent_id"]; hasLegacy {
			t.Fatalf("%s must not emit legacy parent_id", label)
		}
		procs, ok := payload["processes"].([]any)
		if !ok || len(procs) != 1 {
			t.Fatalf("%s processes = %#v, want 1 item", label, payload["processes"])
		}
		p := procs[0].(map[string]any)
		if p["outcome"] != "error" {
			t.Fatalf("%s process outcome = %v, want error", label, p["outcome"])
		}
		if _, hasFlat := p["error_message"]; hasFlat {
			t.Fatalf("%s process must not emit flat error_message", label)
		}
		if _, hasFlatAttr := p["table"]; hasFlatAttr {
			t.Fatalf("%s process must not flatten table onto root", label)
		}
		procAttrs, ok := p["attrs"].(map[string]any)
		if !ok || procAttrs["table"] != "orders" {
			t.Fatalf("%s process attrs = %#v, want table=orders", label, p["attrs"])
		}
		procErr, ok := p["error"].(map[string]any)
		if !ok || procErr["message"] != "deadlock" {
			t.Fatalf("%s process error = %#v, want message=deadlock", label, p["error"])
		}
	}

	b1, err := JSONEncoder().EncodeEvent(nil, ev)
	if err != nil {
		t.Fatalf("JSONEncoder: %v", err)
	}
	check(t, "JSONEventEncoder", b1)

	b2, err := DefaultSchema().Encode(newEventView(ev))
	if err != nil {
		t.Fatalf("DefaultSchema: %v", err)
	}
	check(t, "DefaultSchema", b2)
}

func TestGoTriStateErrorRetriable(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		wantKey   bool
		wantValue bool
	}{
		{name: "unset", err: errors.New("plain"), wantKey: false},
		{name: "explicit_true", err: &parityRetriableErr{msg: "retry", retriable: true}, wantKey: true, wantValue: true},
		{name: "explicit_false", err: &parityRetriableErr{msg: "fatal", retriable: false}, wantKey: true, wantValue: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Dev().WithService("err-svc")
			logger, err := New(cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			defer logger.Close()
			ctx := logger.StartEvent(context.Background(), Params{Event: "err.test"})
			_ = logger.FinishError(ctx, tc.err)
			ev := loadEvent(ctx)

			for _, mode := range []string{"encoder", "schema"} {
				var raw []byte
				if mode == "encoder" {
					raw, err = JSONEncoder().EncodeEvent(nil, ev)
				} else {
					raw, err = DefaultSchema().Encode(newEventView(ev))
				}
				if err != nil {
					t.Fatalf("%s encode: %v", mode, err)
				}
				var payload map[string]any
				if err := json.Unmarshal(raw, &payload); err != nil {
					t.Fatalf("%s unmarshal: %v", mode, err)
				}
				errObj := payload["error"].(map[string]any)
				val, present := errObj["retriable"]
				if present != tc.wantKey {
					t.Fatalf("%s retriable present=%v, want %v (obj=%#v)", mode, present, tc.wantKey, errObj)
				}
				if tc.wantKey && val != tc.wantValue {
					t.Fatalf("%s retriable=%v, want %v", mode, val, tc.wantValue)
				}
			}
		})
	}
}
