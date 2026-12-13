package core

import (
	cr "crypto/rand"
	"encoding/hex"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// W3C Trace Context support for distributed tracing.
// Implements trace_id and span_id generation according to W3C Trace Context specification.
// Requirements: 39.1, 39.2, 39.3, 39.4, 39.5, 39.6, 39.7, 39.8

// traceRand is a fast PRNG for trace/span ID generation.
// These IDs are unique identifiers, not cryptographic secrets, so a fast PRNG is appropriate.
// The PRNG is seeded from crypto/rand at init time for uniqueness across processes.
var (
	traceRand       *rand.Rand
	traceRandMu     sync.Mutex
	fallbackCounter atomic.Uint64

	// readEntropy is the entropy source used when the process PRNG is
	// unavailable. It is a variable so tests can simulate entropy failure.
	readEntropy = cr.Read
)

func init() {
	// Seed from crypto/rand once at init for cross-process uniqueness.
	// After init, all ID generation uses the fast PRNG (~10ns vs ~300ns for crypto/rand).
	var seed [32]byte
	if _, err := cr.Read(seed[:]); err == nil {
		traceRand = rand.New(rand.NewChaCha8(seed))
	}
}

// isAllZero reports whether every byte in b is zero.
func isAllZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

// fillFallback fills b with a best-effort, guaranteed-non-zero value for the
// extremely rare case where both crypto/rand and the process PRNG are
// unavailable. It mixes the current time with an atomic counter so successive
// fallbacks differ; it is not cryptographically secure, but it never produces
// the reserved all-zero ID that W3C Trace Context forbids.
func fillFallback(b []byte) {
	n := uint64(time.Now().UnixNano())
	c := fallbackCounter.Add(1)
	for i := range b {
		shift := uint(8 * (i % 8))
		b[i] = byte(n>>shift) ^ byte(c>>shift)
	}
	// W3C Trace Context reserves the all-zero ID. Guarantee we never emit it,
	// even in the impossible case that the mixed value above is all zeros.
	if isAllZero(b) {
		b[len(b)-1] = byte(c | 1)
	}
}

// TraceContext holds trace_id and span_id together for single-generation.
type TraceContext struct {
	TraceID string
	SpanID  string
}

// GenerateTraceContext generates both trace_id and span_id in a single PRNG call.
// This reduces 2 syscalls to 1 lock+generate operation.
func GenerateTraceContext() TraceContext {
	var buf [24]byte // 16 bytes trace + 8 bytes span
	traceRandMu.Lock()
	if traceRand != nil {
		for i := range buf {
			buf[i] = byte(traceRand.Uint32())
		}
		traceRandMu.Unlock()
	} else {
		traceRandMu.Unlock()
		if _, err := readEntropy(buf[:]); err != nil {
			fillFallback(buf[:])
		}
	}
	if isAllZero(buf[:16]) {
		fillFallback(buf[:16])
	}
	if isAllZero(buf[16:24]) {
		fillFallback(buf[16:24])
	}
	return TraceContext{
		TraceID: hex.EncodeToString(buf[:16]),
		SpanID:  hex.EncodeToString(buf[16:24]),
	}
}

// GenerateTraceID generates a new W3C Trace Context trace-id (32 hex characters, 16 bytes).
// Format: 32 lowercase hex characters representing a 16-byte array.
// Example: "0af7651916cd43dd8448eb211c80319c"
// Requirements: 39.6
func GenerateTraceID() string {
	var b [16]byte
	traceRandMu.Lock()
	if traceRand != nil {
		for i := range b {
			b[i] = byte(traceRand.Uint32())
		}
		traceRandMu.Unlock()
	} else {
		traceRandMu.Unlock()
		if _, err := readEntropy(b[:]); err != nil {
			fillFallback(b[:])
		}
	}
	if isAllZero(b[:]) {
		fillFallback(b[:])
	}
	return hex.EncodeToString(b[:])
}

// GenerateSpanID generates a new W3C Trace Context span-id (16 hex characters, 8 bytes).
// Format: 16 lowercase hex characters representing an 8-byte array.
// Example: "00f067aa0ba902b7"
// Requirements: 39.6
func GenerateSpanID() string {
	var b [8]byte
	traceRandMu.Lock()
	if traceRand != nil {
		for i := range b {
			b[i] = byte(traceRand.Uint32())
		}
		traceRandMu.Unlock()
	} else {
		traceRandMu.Unlock()
		if _, err := readEntropy(b[:]); err != nil {
			fillFallback(b[:])
		}
	}
	if isAllZero(b[:]) {
		fillFallback(b[:])
	}
	return hex.EncodeToString(b[:])
}

// IsValidTraceID checks if a trace ID is valid according to W3C Trace Context spec.
// Valid trace IDs are 32 hex characters and not all zeros.
func IsValidTraceID(traceID string) bool {
	if len(traceID) != 32 {
		return false
	}
	allZeros := true
	for _, c := range traceID {
		if c != '0' {
			allZeros = false
		}
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
			return false
		}
	}
	return !allZeros
}

// IsValidSpanID checks if a span ID is valid according to W3C Trace Context spec.
// Valid span IDs are 16 hex characters and not all zeros.
func IsValidSpanID(spanID string) bool {
	if len(spanID) != 16 {
		return false
	}
	allZeros := true
	for _, c := range spanID {
		if c != '0' {
			allZeros = false
		}
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
			return false
		}
	}
	return !allZeros
}

func isASCIIHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
			return false
		}
	}
	return true
}

func normalizeHexLower(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

func isValidTraceVersion(version string) bool {
	v := strings.TrimSpace(version)
	if len(v) != 2 || !isASCIIHex(v) {
		return false
	}
	return !strings.EqualFold(v, "ff")
}

// IsValidTraceFlags reports whether flags is a valid 2-character hex W3C trace-flags value.
func IsValidTraceFlags(flags string) bool {
	f := strings.TrimSpace(flags)
	return len(f) == 2 && isASCIIHex(f)
}

// IsSampledTraceFlags returns (sampled, true) if flags is a valid 2-character hex
// W3C trace-flags value, checking bit 0 (`flags & 0x01`). Returns (false, false) if invalid.
func IsSampledTraceFlags(flags string) (bool, bool) {
	f := strings.TrimSpace(flags)
	if !IsValidTraceFlags(f) {
		return false, false
	}
	val, err := strconv.ParseUint(f, 16, 8)
	if err != nil {
		return false, false
	}
	return (val & 0x01) != 0, true
}

// W3CTraceContext represents a parsed W3C Trace Context (`traceparent` + optional `tracestate`).
type W3CTraceContext struct {
	Version    string
	TraceID    string
	SpanID     string
	TraceFlags string
	TraceState string
}

// IsSampled reports whether the W3C sampled bit (`trace_flags & 0x01`) is set.
func (c W3CTraceContext) IsSampled() bool {
	sampled, ok := IsSampledTraceFlags(c.TraceFlags)
	return ok && sampled
}

// Traceparent formats the context as a canonical lowercase W3C traceparent header.
func (c W3CTraceContext) Traceparent() (string, bool) {
	return FormatTraceparent(c.TraceID, c.SpanID, c.TraceFlags, c.Version)
}

// ParseTraceparent parses and validates a W3C traceparent header value.
// Returns (ctx, true) on valid input with all hex fields normalized to lowercase,
// or (zero, false) on malformed input.
func ParseTraceparent(header string) (W3CTraceContext, bool) {
	trimmed := strings.TrimSpace(header)
	if trimmed == "" {
		return W3CTraceContext{}, false
	}
	parts := strings.Split(trimmed, "-")
	if len(parts) != 4 {
		return W3CTraceContext{}, false
	}
	version, traceID, spanID, flags := parts[0], parts[1], parts[2], parts[3]
	if !isValidTraceVersion(version) || !IsValidTraceID(traceID) || !IsValidSpanID(spanID) || !IsValidTraceFlags(flags) {
		return W3CTraceContext{}, false
	}
	return W3CTraceContext{
		Version:    strings.ToLower(version),
		TraceID:    strings.ToLower(traceID),
		SpanID:     strings.ToLower(spanID),
		TraceFlags: strings.ToLower(flags),
	}, true
}

// FormatTraceparent formats a W3C traceparent header value, normalizing hex to lowercase.
// Empty version defaults to "00" and empty traceFlags defaults to "01".
func FormatTraceparent(traceID, spanID, traceFlags, version string) (string, bool) {
	tid := strings.TrimSpace(traceID)
	sid := strings.TrimSpace(spanID)
	if !IsValidTraceID(tid) || !IsValidSpanID(sid) {
		return "", false
	}
	ver := strings.TrimSpace(version)
	if ver == "" {
		ver = "00"
	}
	if !isValidTraceVersion(ver) {
		return "", false
	}
	fl := strings.TrimSpace(traceFlags)
	if fl == "" {
		fl = "01"
	}
	if !IsValidTraceFlags(fl) {
		return "", false
	}
	return strings.ToLower(ver) + "-" + strings.ToLower(tid) + "-" + strings.ToLower(sid) + "-" + strings.ToLower(fl), true
}
