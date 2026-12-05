package core

import (
	"context"
	"encoding/json"
	"testing"
)

type ctxKey string

const ctxCaptureKey ctxKey = "ctx-key"

type contextCaptureSink struct {
	val any
}

func (s *contextCaptureSink) Name() string { return "context-capture" }

func (s *contextCaptureSink) WriteEvent(ctx context.Context, _ []byte, _ *Event) error {
	s.val = ctx.Value(ctxCaptureKey)
	return nil
}

func (s *contextCaptureSink) Flush(context.Context) error { return nil }
func (s *contextCaptureSink) Close(context.Context) error { return nil }

func TestInfoContextUsesCallerContextForSyncWrites(t *testing.T) {
	sink := &contextCaptureSink{}
	cfg := Test()
	cfg.Sinks = []Sink{sink}

	l, err := New(cfg)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}

	ctx := context.WithValue(context.Background(), ctxCaptureKey, "ctx-value")
	l.InfoContext(ctx, "msg", "event")

	if sink.val != "ctx-value" {
		t.Fatalf("expected sink to receive caller context value, got %#v", sink.val)
	}
}

func TestDebugAndDebugContextKeepDebugLevel(t *testing.T) {
	sink := NewMockSink()
	cfg := Test()
	cfg.Sinks = []Sink{sink}

	l, err := New(cfg)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}

	l.Debug("debug")
	l.DebugContext(context.Background(), "debug context", "debug.context")

	events := sink.Events()
	if len(events) != 2 {
		t.Fatalf("captured %d events, want 2", len(events))
	}
	for _, ev := range events {
		if ev.Level != LevelDebug {
			t.Errorf("event %q level = %q, want debug", ev.Event, ev.Level)
		}
	}
}
func TestDebugSeverityIsSerialized(t *testing.T) {
	for _, tc := range []struct {
		name   string
		params Params
		want   string
	}{
		{name: "explicit debug", params: (Params{Event: "explicit.debug"}).WithLevel(LevelDebug), want: "debug"},
		{name: "omitted defaults to info", params: Params{Event: "omitted.level"}, want: "info"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sink := &captureSink{}
			cfg := Test()
			cfg.Sinks = []Sink{sink}
			l, err := New(cfg)
			if err != nil {
				t.Fatalf("new logger: %v", err)
			}

			if err := l.EmitEvent(buildEvent(tc.params, &cfg)); err != nil {
				t.Fatalf("emit event: %v", err)
			}

			var payload map[string]any
			if err := json.Unmarshal(sink.last, &payload); err != nil {
				t.Fatalf("unmarshal serialized event: %v", err)
			}
			if got, _ := payload["level"].(string); got != tc.want {
				t.Errorf("serialized level = %q, want %q", got, tc.want)
			}
		})
	}
}
