package core

import (
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"
)

const (
	defaultDiagnosticInterval = 30 * time.Second
	maxDiagnosticErrorLen     = 256
)

var authTokenPattern = regexp.MustCompile(`(?i)\b(Bearer|Basic)\s+[^\s,;]+`)

func isSilentErrorsEnv() bool {
	val := strings.ToLower(strings.TrimSpace(os.Getenv("LOZA_SILENT_ERRORS")))
	switch val {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

func shouldEmitStderrDiagnostics(env string, silent bool) bool {
	if silent || isSilentErrorsEnv() {
		return false
	}
	return !strings.EqualFold(strings.TrimSpace(env), "test")
}

func sanitizeDiagnosticError(err error) string {
	if err == nil {
		return "unknown error"
	}
	msg := err.Error()
	msg = strings.ReplaceAll(msg, "\r", " ")
	msg = strings.ReplaceAll(msg, "\n", " ")
	msg = authTokenPattern.ReplaceAllString(msg, "$1 <redacted>")
	if apiKey := strings.TrimSpace(os.Getenv("LOZA_API_KEY")); apiKey != "" {
		msg = strings.ReplaceAll(msg, apiKey, "<redacted>")
	}
	msg = strings.TrimSpace(msg)
	if len(msg) > maxDiagnosticErrorLen {
		msg = msg[:maxDiagnosticErrorLen] + "..."
	}
	return msg
}

func diagnosticRemediationHint(msg string) string {
	lower := strings.ToLower(msg)
	switch {
	case strings.Contains(lower, "401") || strings.Contains(lower, "403") ||
		strings.Contains(lower, "unauthorized") || strings.Contains(lower, "forbidden"):
		return "check LOZA_API_KEY or collector authentication settings"
	case strings.Contains(lower, "connection refused") || strings.Contains(lower, "no such host") ||
		strings.Contains(lower, "unreachable") || strings.Contains(lower, "timeout") ||
		strings.Contains(lower, "deadline exceeded") || strings.Contains(lower, "dial tcp"):
		return "verify the collector is running and reachable"
	case strings.Contains(lower, "429") || strings.Contains(lower, "500") ||
		strings.Contains(lower, "502") || strings.Contains(lower, "503") || strings.Contains(lower, "504"):
		return "collector is overloaded or unavailable; check collector health"
	default:
		return "configure StatsHandler to handle delivery errors or set LOZA_SILENT_ERRORS=true to silence"
	}
}

// stderrDiagnostics emits rate-limited diagnostic warnings to stderr when no
// custom error handler is attached. It emits on the first failure immediately
// and then at most once per interval (default 30s).
type stderrDiagnostics struct {
	mu          sync.Mutex
	sdkName     string
	interval    time.Duration
	lastEmitted time.Time
	hasEmitted  bool
	suppressed  int64
	writer      io.Writer
	now         func() time.Time
	env         string
	silent      bool
}

func newStderrDiagnostics(env string, silent bool) *stderrDiagnostics {
	return &stderrDiagnostics{
		sdkName:  "loza-go",
		interval: defaultDiagnosticInterval,
		writer:   os.Stderr,
		now:      time.Now,
		env:      env,
		silent:   silent,
	}
}

func (d *stderrDiagnostics) Report(err error) {
	if d == nil || err == nil {
		return
	}
	if !shouldEmitStderrDiagnostics(d.env, d.silent) {
		return
	}

	nowFn := d.now
	if nowFn == nil {
		nowFn = time.Now
	}
	now := nowFn()

	interval := d.interval
	if interval <= 0 {
		interval = defaultDiagnosticInterval
	}

	d.mu.Lock()
	if d.hasEmitted && now.Sub(d.lastEmitted) < interval {
		d.suppressed++
		d.mu.Unlock()
		return
	}
	suppressed := d.suppressed
	d.suppressed = 0
	d.lastEmitted = now
	d.hasEmitted = true
	w := d.writer
	sdkName := d.sdkName
	d.mu.Unlock()

	if w == nil {
		w = os.Stderr
	}
	if sdkName == "" {
		sdkName = "loza-go"
	}

	summary := sanitizeDiagnosticError(err)
	hint := diagnosticRemediationHint(summary)
	var line string
	if suppressed > 0 {
		line = fmt.Sprintf("[%s] collector delivery failed: %s (%d failures suppressed since last warning; hint: %s)\n", sdkName, summary, suppressed, hint)
	} else {
		line = fmt.Sprintf("[%s] collector delivery failed: %s (hint: %s)\n", sdkName, summary, hint)
	}

	// Never fail or block application code on stderr write errors.
	func() {
		defer func() { _ = recover() }()
		_, _ = io.WriteString(w, line)
	}()
}
