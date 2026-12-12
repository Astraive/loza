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

// ExtractedHTTPTraceContext holds trace and request correlation values extracted from HTTP headers.
type ExtractedHTTPTraceContext struct {
	TraceID      string
	SpanID       string
	TraceFlags   string
	TraceState   string
	TraceVersion string
	RequestID    string
	FromW3C      bool
}

func getHeaderCI(header http.Header, name string) string {
	if header == nil {
		return ""
	}
	if v := strings.TrimSpace(header.Get(name)); v != "" {
		return v
	}
	for k, vals := range header {
		if strings.EqualFold(k, name) {
			for _, v := range vals {
				if trimmed := strings.TrimSpace(v); trimmed != "" {
					return trimmed
				}
			}
		}
	}
	return ""
}

// InjectHTTPHeaderCarrier injects LOZA and trace context into headers.
// When an active valid OpenTelemetry span exists in ctx, OpenTelemetry propagation
// is used; otherwise standalone W3C traceparent/tracestate headers are formatted
// directly from the active LOZA Event context.
func InjectHTTPHeaderCarrier(ctx context.Context, header http.Header) http.Header {
	if header == nil {
		header = make(http.Header)
	}
	if rid := RequestIDFromContext(ctx); rid != "" {
		header.Set("X-Request-ID", rid)
	}

	ev := loadEvent(ctx)
	var tid, sid, flags, version, traceState string
	if ev != nil {
		ev.MuLock()
		if !trace.SpanContextFromContext(ctx).IsValid() && (ev.TraceID == "" || ev.SpanID == "") {
			ev.ensureTraceContext()
		}
		tid = ev.TraceID
		sid = ev.SpanID
		flags = ev.TraceFlags
		version = ev.TraceVersion
		traceState = ev.TraceState
		ev.MuUnlock()
	}

	if tid != "" {
		header.Set("X-Trace-ID", tid)
	}
	if sid != "" {
		header.Set("X-Span-ID", sid)
	}

	sc := trace.SpanContextFromContext(ctx)
	if sc.IsValid() {
		propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(header))
		if getHeaderCI(header, "tracestate") == "" && traceState != "" {
			header.Set("tracestate", traceState)
		}
		return header
	}

	if tp, ok := FormatTraceparent(tid, sid, flags, version); ok {
		header.Set("traceparent", tp)
	}
	if traceState != "" {
		header.Set("tracestate", traceState)
	}
	return header
}

// ExtractHTTPTraceContext extracts W3C Trace Context (`traceparent`, `tracestate`)
// and legacy correlation headers (`X-Trace-ID`, `X-Span-ID`, `X-Request-ID`)
// case-insensitively, interoperating with OpenTelemetry when present and falling
// back safely when `traceparent` is missing or malformed.
func ExtractHTTPTraceContext(ctx context.Context, header http.Header) ExtractedHTTPTraceContext {
	var out ExtractedHTTPTraceContext
	if header != nil {
		out.RequestID = getHeaderCI(header, "X-Request-ID")
		out.TraceState = getHeaderCI(header, "tracestate")
		if rawTP := getHeaderCI(header, "traceparent"); rawTP != "" {
			if parsed, ok := ParseTraceparent(rawTP); ok {
				out.TraceID = parsed.TraceID
				out.SpanID = parsed.SpanID
				out.TraceFlags = parsed.TraceFlags
				out.TraceVersion = parsed.Version
				out.FromW3C = true
				return out
			}
		}
		out.TraceID = getHeaderCI(header, "X-Trace-ID")
		out.SpanID = getHeaderCI(header, "X-Span-ID")
	}

	if out.TraceID == "" && ctx != nil {
		sc := trace.SpanContextFromContext(ctx)
		if sc.IsValid() {
			out.TraceID = sc.TraceID().String()
			out.SpanID = sc.SpanID().String()
			out.TraceFlags = sc.TraceFlags().String()
			if out.TraceState == "" {
				out.TraceState = sc.TraceState().String()
			}
		}
	}
	return out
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
	attrs := make([]Attr, 0, 3)
	if rid := getHeaderCI(header, "X-Request-ID"); rid != "" {
		attrs = append(attrs, RequestID(rid))
	}
	traceID := getHeaderCI(header, "X-Trace-ID")
	spanID := getHeaderCI(header, "X-Span-ID")
	if traceID == "" || spanID == "" {
		if rawTP := getHeaderCI(header, "traceparent"); rawTP != "" {
			if parsed, ok := ParseTraceparent(rawTP); ok {
				if traceID == "" {
					traceID = parsed.TraceID
				}
				if spanID == "" {
					spanID = parsed.SpanID
				}
			}
		}
	}
	if traceID == "" || spanID == "" {
		otelCtx := propagation.TraceContext{}.Extract(ctx, propagation.HeaderCarrier(header))
		otelTraceID, otelSpanID := TraceFromOTel(otelCtx)
		if traceID == "" {
			traceID = otelTraceID
		}
		if spanID == "" {
			spanID = otelSpanID
		}
	}
	if traceID != "" {
		attrs = append(attrs, TraceID(traceID))
	}
	if spanID != "" {
		attrs = append(attrs, SpanID(spanID))
	}
	return attrs
}
