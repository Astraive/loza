package otel

import (
	"context"
	"net/http"

	"github.com/astraive/loza/sdks/go"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func init() {
	RegisterBridge()
}

// RegisterBridge registers the OpenTelemetry span context extractor and W3C
// traceparent/tracestate injector with the core LOZA SDK.
//
// It is called automatically when this package is imported.
func RegisterBridge() {
	loza.RegisterTraceExtractor(TraceFromOTel)
	loza.RegisterTraceInjector(InjectOTelHeaders)
}

// TraceFromOTel returns trace and span IDs from the current OpenTelemetry span context.
func TraceFromOTel(ctx context.Context) (traceID string, spanID string) {
	if ctx == nil {
		return "", ""
	}
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return "", ""
	}
	return sc.TraceID().String(), sc.SpanID().String()
}

// InjectOTelHeaders injects W3C traceparent/tracestate headers from the active
// OpenTelemetry span context in ctx into header.
func InjectOTelHeaders(ctx context.Context, header http.Header) bool {
	if ctx == nil || header == nil {
		return false
	}
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return false
	}
	propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(header))
	return true
}

// TraceAttrs extracts trace context identifiers from ctx as loza attrs.
func TraceAttrs(ctx context.Context) []loza.Attr {
	traceID, spanID := TraceFromOTel(ctx)
	if traceID == "" || spanID == "" {
		return nil
	}
	return []loza.Attr{
		loza.TraceID(traceID),
		loza.SpanID(spanID),
	}
}

// EnrichTrace extracts and appends trace attrs to an active LOZA event in ctx.
// It returns the error from loza.Enrich so callers can detect failed enrichment
// (for example when the active event is no longer mutable). It returns nil when
// there are no trace attrs to add.
func EnrichTrace(ctx context.Context) error {
	attrs := TraceAttrs(ctx)
	if len(attrs) == 0 {
		return nil
	}
	return loza.Enrich(ctx, attrs...)
}
