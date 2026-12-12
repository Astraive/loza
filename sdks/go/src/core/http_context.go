package core

import (
	"context"
	"encoding/hex"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"sync"
)

var strictAttrKeyPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$`)

// TraceContextExtractor extracts trace and span IDs from a context (for example,
// from an OpenTelemetry span registered by github.com/astraive/loza/sdks/go/src/integrations/otel).
type TraceContextExtractor func(ctx context.Context) (traceID string, spanID string)

// TraceHeaderInjector injects trace propagation headers (such as W3C traceparent
// and tracestate) from ctx into header, returning true if headers were injected.
type TraceHeaderInjector func(ctx context.Context, header http.Header) bool

var (
	traceHooksMu   sync.RWMutex
	traceExtractor TraceContextExtractor
	traceInjector  TraceHeaderInjector
)

// RegisterTraceExtractor registers a pluggable trace context extractor hook.
// Passing nil clears the registered extractor.
func RegisterTraceExtractor(fn TraceContextExtractor) {
	traceHooksMu.Lock()
	traceExtractor = fn
	traceHooksMu.Unlock()
}

// RegisterTraceInjector registers a pluggable trace header injector hook.
// Passing nil clears the registered injector.
func RegisterTraceInjector(fn TraceHeaderInjector) {
	traceHooksMu.Lock()
	traceInjector = fn
	traceHooksMu.Unlock()
}

// ExtractTraceFromContext extracts trace and span IDs from ctx using the
// registered trace extractor hook, if any.
func ExtractTraceFromContext(ctx context.Context) (traceID string, spanID string) {
	if ctx == nil {
		return "", ""
	}
	traceHooksMu.RLock()
	fn := traceExtractor
	traceHooksMu.RUnlock()
	if fn == nil {
		return "", ""
	}
	return fn(ctx)
}

// ParseTraceparent parses a W3C traceparent header (`00-<trace-id>-<span-id>-<flags>`).
func ParseTraceparent(header string) (traceID string, spanID string, flags byte, ok bool) {
	parts := strings.Split(strings.TrimSpace(header), "-")
	if len(parts) < 4 {
		return "", "", 0, false
	}
	version := strings.ToLower(parts[0])
	if len(version) != 2 || version == "ff" {
		return "", "", 0, false
	}
	if _, err := hex.DecodeString(version); err != nil {
		return "", "", 0, false
	}
	// Version 00 must have exactly 4 fields.
	if version == "00" && len(parts) != 4 {
		return "", "", 0, false
	}

	tid := strings.ToLower(parts[1])
	sid := strings.ToLower(parts[2])
	if !IsValidTraceID(tid) || !IsValidSpanID(sid) {
		return "", "", 0, false
	}

	flagsHex := strings.ToLower(parts[3])
	if len(flagsHex) != 2 {
		return "", "", 0, false
	}
	flagBytes, err := hex.DecodeString(flagsHex)
	if err != nil || len(flagBytes) != 1 {
		return "", "", 0, false
	}
	return tid, sid, flagBytes[0], true
}

// FormatTraceparent formats a W3C traceparent header value if traceID and spanID
// are valid W3C hex identifiers. Returns "" if either identifier is invalid.
func FormatTraceparent(traceID, spanID string, sampled bool) string {
	tid := strings.ToLower(strings.TrimSpace(traceID))
	sid := strings.ToLower(strings.TrimSpace(spanID))
	if !IsValidTraceID(tid) || !IsValidSpanID(sid) {
		return ""
	}
	flags := "00"
	if sampled {
		flags = "01"
	}
	return fmt.Sprintf("00-%s-%s-%s", tid, sid, flags)
}

func injectTraceHeaders(ctx context.Context, header http.Header) bool {
	if ctx == nil || header == nil {
		return false
	}
	traceHooksMu.RLock()
	injector := traceInjector
	traceHooksMu.RUnlock()
	if injector != nil && injector(ctx, header) {
		return true
	}

	tid := TraceIDFromContext(ctx)
	sid := SpanIDFromContext(ctx)
	if tid == "" || sid == "" {
		extTID, extSID := ExtractTraceFromContext(ctx)
		if tid == "" {
			tid = extTID
		}
		if sid == "" {
			sid = extSID
		}
	}
	if tp := FormatTraceparent(tid, sid, true); tp != "" {
		header.Set("traceparent", tp)
		return true
	}
	return false
}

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
	injectTraceHeaders(ctx, header)
	return header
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
	if rid := strings.TrimSpace(header.Get("X-Request-ID")); rid != "" {
		attrs = append(attrs, RequestID(rid))
	}
	traceID := strings.TrimSpace(header.Get("X-Trace-ID"))
	spanID := strings.TrimSpace(header.Get("X-Span-ID"))
	if traceID == "" || spanID == "" {
		if tpTraceID, tpSpanID, _, ok := ParseTraceparent(header.Get("traceparent")); ok {
			if traceID == "" {
				traceID = tpTraceID
			}
			if spanID == "" {
				spanID = tpSpanID
			}
		}
	}
	if traceID == "" || spanID == "" {
		extTraceID, extSpanID := ExtractTraceFromContext(ctx)
		if traceID == "" {
			traceID = extTraceID
		}
		if spanID == "" {
			spanID = extSpanID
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
