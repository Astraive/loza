package core

import (
	"context"
	"net/http"
	"regexp"
	"strings"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

var strictAttrKeyPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$`)

// RequestIDFromHTTP resolves request id from header, then active event context.
func RequestIDFromHTTP(r *http.Request) string {
	if r == nil {
		return ""
	}
	if v := strings.TrimSpace(r.Header.Get("X-Request-ID")); v != "" {
		return v
	}
	return RequestIDFromContext(r.Context())
}

// TraceFromOTel returns trace and span ids from the current OTel span context.
func TraceFromOTel(ctx context.Context) (traceID string, spanID string) {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return "", ""
	}
	return sc.TraceID().String(), sc.SpanID().String()
}

// InjectHTTPHeaders injects LOZA + trace context headers into an outbound request.
func InjectHTTPHeaders(req *http.Request) {
	if req == nil {
		return
	}
	req.Header = InjectHTTPHeaderCarrier(req.Context(), req.Header)
}

// InjectHTTPHeaderCarrier injects LOZA and trace context into headers.
func InjectHTTPHeaderCarrier(ctx context.Context, header http.Header) http.Header {
	if header == nil {
		header = make(http.Header)
	}
	if rid := RequestIDFromContext(ctx); rid != "" {
		header.Set("X-Request-ID", rid)
	}
	if tid := TraceIDFromContext(ctx); tid != "" {
		header.Set("X-Trace-ID", tid)
	}
	if sid := SpanIDFromContext(ctx); sid != "" {
		header.Set("X-Span-ID", sid)
	}
	propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(header))
	return header
}

// ExtractedHTTPContext holds inbound HTTP correlation and W3C Trace Context fields.
type ExtractedHTTPContext struct {
	RequestID   string
	TraceID     string
	SpanID      string
	ParentID    string
	TraceState  string
	SpanContext trace.SpanContext
}

// ExtractHTTPContextFromRequest extracts W3C traceparent/tracestate (with X-Trace-ID and
// X-Request-ID fallback) from r and stores the active OpenTelemetry SpanContext on r.Context().
func ExtractHTTPContextFromRequest(r *http.Request) (context.Context, ExtractedHTTPContext) {
	if r == nil {
		return ExtractHTTPContext(context.Background(), nil)
	}
	return ExtractHTTPContext(r.Context(), r.Header)
}

// ExtractHTTPContext parses W3C traceparent and tracestate headers, stores the active
// OpenTelemetry SpanContext (including TraceState) on ctx for outbound propagation,
// and falls back cleanly to X-Trace-ID / X-Request-ID or freshly generated IDs when
// traceparent is absent or invalid.
func ExtractHTTPContext(ctx context.Context, header http.Header) (context.Context, ExtractedHTTPContext) {
	if ctx == nil {
		ctx = context.Background()
	}

	var result ExtractedHTTPContext
	if header != nil {
		result.RequestID = strings.TrimSpace(header.Get("X-Request-ID"))
		otelCtx := propagation.TraceContext{}.Extract(ctx, propagation.HeaderCarrier(header))
		remoteSC := trace.SpanContextFromContext(otelCtx)
		if remoteSC.IsValid() {
			result.TraceID = remoteSC.TraceID().String()
			result.ParentID = remoteSC.SpanID().String()
			result.SpanID = GenerateSpanID()
			result.TraceState = remoteSC.TraceState().String()

			if localSpanID, err := trace.SpanIDFromHex(result.SpanID); err == nil {
				localSC := trace.NewSpanContext(trace.SpanContextConfig{
					TraceID:    remoteSC.TraceID(),
					SpanID:     localSpanID,
					TraceFlags: remoteSC.TraceFlags(),
					TraceState: remoteSC.TraceState(),
					Remote:     false,
				})
				result.SpanContext = localSC
				ctx = trace.ContextWithSpanContext(ctx, localSC)
			} else {
				result.SpanContext = remoteSC
				ctx = trace.ContextWithSpanContext(ctx, remoteSC)
			}
			return ctx, result
		}

		result.TraceID = strings.TrimSpace(header.Get("X-Trace-ID"))
	}

	if result.TraceID == "" {
		result.TraceID = GenerateTraceID()
	}
	result.SpanID = GenerateSpanID()

	if otelTraceID, err := trace.TraceIDFromHex(result.TraceID); err == nil {
		if localSpanID, err := trace.SpanIDFromHex(result.SpanID); err == nil {
			localSC := trace.NewSpanContext(trace.SpanContextConfig{
				TraceID:    otelTraceID,
				SpanID:     localSpanID,
				TraceFlags: trace.FlagsSampled,
				Remote:     false,
			})
			result.SpanContext = localSC
			ctx = trace.ContextWithSpanContext(ctx, localSC)
		}
	}

	return ctx, result
}

// ExtractHTTPHeaders converts common tracing/request headers into attrs.
func ExtractHTTPHeaders(r *http.Request) []Attr {
	if r == nil {
		return nil
	}
	return ExtractHTTPHeaderAttrsWithContext(r.Context(), r.Header)
}

// ExtractHTTPHeaderAttrs converts common tracing/request headers into attrs.
func ExtractHTTPHeaderAttrs(header http.Header) []Attr {
	return ExtractHTTPHeaderAttrsWithContext(context.Background(), header)
}

// ExtractHTTPHeaderAttrsWithContext converts common tracing/request headers into attrs.
func ExtractHTTPHeaderAttrsWithContext(ctx context.Context, header http.Header) []Attr {
	if header == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	attrs := make([]Attr, 0, 3)
	if rid := strings.TrimSpace(header.Get("X-Request-ID")); rid != "" {
		attrs = append(attrs, RequestID(rid))
	}

	otelCtx := propagation.TraceContext{}.Extract(ctx, propagation.HeaderCarrier(header))
	traceID, spanID := TraceFromOTel(otelCtx)
	if traceID == "" {
		traceID = strings.TrimSpace(header.Get("X-Trace-ID"))
	}
	if spanID == "" {
		spanID = strings.TrimSpace(header.Get("X-Span-ID"))
	}
	if traceID != "" {
		attrs = append(attrs, TraceID(traceID))
	}
	if spanID != "" {
		attrs = append(attrs, SpanID(spanID))
	}
	return attrs
}
