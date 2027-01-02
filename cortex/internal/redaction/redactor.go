package redaction

import (
	"regexp"
	"strings"

	"github.com/rs/zerolog/log"
)

var (
	emailRegex = regexp.MustCompile(`[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}`)
	ipRegex    = regexp.MustCompile(`\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b`)
	ccRegex    = regexp.MustCompile(`\b\d{4}[\- ]?\d{4}[\- ]?\d{4}[\- ]?\d{4}\b`)
	ssnRegex   = regexp.MustCompile(`\b\d{3}-\d{2}-\d{4}\b`)
	phoneRegex = regexp.MustCompile(`\b\+?1?[\- ]?\(?\d{3}\)?[\- ]?\d{3}[\- ]?\d{4}\b`)

	defaultSensitiveKeys = []string{
		"password", "secret", "token", "api_key", "apikey", "authorization", "credit_card", "ssn", "email",
	}
)

// Config defines PII redaction settings.
type Config struct {
	Mode      Mode     `yaml:"mode"`
	Blocklist []string `yaml:"blocklist"`
	Allowlist []string `yaml:"allowlist"`
}

// Mode controls redaction behavior.
type Mode string

const (
	ModeEnforce  Mode = "enforce"
	ModeLog      Mode = "log"
	ModeDisabled Mode = "disabled"
)

// normalizeMode maps a configured mode to an effective one. Empty and
// unrecognized values fail closed to ModeEnforce so that a misconfiguration
// can never turn redaction into a silent pass-through.
func normalizeMode(mode Mode) Mode {
	switch mode {
	case ModeEnforce, ModeLog, ModeDisabled:
		return mode
	default:
		log.Warn().Str("mode", string(mode)).Msg("unknown redaction mode, defaulting to enforce")
		return ModeEnforce
	}
}

// Redactor detects and optionally redacts PII from event data.
type Redactor struct {
	mode          Mode
	patterns      []*regexp.Regexp
	sensitiveKeys []string
	allowlist     map[string]bool
}

// enforcing reports whether detected PII must be rewritten. ModeLog is
// observe-only and ModeDisabled is a no-op; every other value (including the
// zero value of a manually constructed Redactor) redacts.
func (r *Redactor) enforcing() bool {
	return r.mode != ModeLog && r.mode != ModeDisabled
}

// New creates a PII redactor with the given mode.
func New(mode Mode) *Redactor {
	return &Redactor{
		mode: normalizeMode(mode),
		patterns: []*regexp.Regexp{
			emailRegex,
			ccRegex,
			ssnRegex,
		},
		sensitiveKeys: defaultSensitiveKeys,
	}
}

// NewStrict creates a PII redactor that catches all patterns including IPs and phone numbers.
func NewStrict(mode Mode) *Redactor {
	return &Redactor{
		mode: normalizeMode(mode),
		patterns: []*regexp.Regexp{
			emailRegex,
			ipRegex,
			ccRegex,
			ssnRegex,
			phoneRegex,
		},
		sensitiveKeys: defaultSensitiveKeys,
	}
}

// NewWithConfig creates a PII redactor from a Config, supporting blocklist and allowlist.
func NewWithConfig(cfg Config) *Redactor {
	allowlist := make(map[string]bool, len(cfg.Allowlist))
	for _, k := range cfg.Allowlist {
		allowlist[strings.ToLower(k)] = true
	}
	mode := normalizeMode(cfg.Mode)

	// Precompute the merged sensitiveKeys slice once so redactString never
	// allocates per call. Build a new slice when blocklist entries are present
	// to avoid mutating the caller's config or defaultSensitiveKeys.
	sensitiveKeys := defaultSensitiveKeys
	if len(cfg.Blocklist) > 0 {
		sensitiveKeys = make([]string, len(defaultSensitiveKeys), len(defaultSensitiveKeys)+len(cfg.Blocklist))
		copy(sensitiveKeys, defaultSensitiveKeys)
		for _, k := range cfg.Blocklist {
			sensitiveKeys = append(sensitiveKeys, strings.ToLower(k))
		}
	}
	patterns := []*regexp.Regexp{emailRegex, ccRegex, ssnRegex}
	if mode == ModeEnforce {
		patterns = append(patterns, ipRegex, phoneRegex)
	}
	return &Redactor{
		mode:          mode,
		patterns:      patterns,
		sensitiveKeys: sensitiveKeys,
		allowlist:     allowlist,
	}
}

// RedactMap walks a map and redacts PII in string values.
func (r *Redactor) RedactMap(data map[string]interface{}) map[string]interface{} {
	if r == nil || r.mode == ModeDisabled || data == nil {
		return data
	}
	return r.walkMap(data)
}

// RedactString redacts PII from a single string value using the given key context.
func (r *Redactor) RedactString(key, value string) string {
	if r == nil || r.mode == ModeDisabled {
		return value
	}
	return r.redactString(key, value)
}

func (r *Redactor) walkMap(data map[string]interface{}) map[string]interface{} {
	if data == nil {
		return nil
	}
	result := make(map[string]interface{}, len(data))
	for k, v := range data {
		switch val := v.(type) {
		case string:
			result[k] = r.redactString(k, val)
		case map[string]interface{}:
			result[k] = r.walkMap(val)
		case []interface{}:
			result[k] = r.walkSlice(val)
		default:
			result[k] = v
		}
	}
	return result
}

func (r *Redactor) walkSlice(data []interface{}) []interface{} {
	if data == nil {
		return nil
	}
	result := make([]interface{}, len(data))
	for i, v := range data {
		switch val := v.(type) {
		case string:
			result[i] = r.redactString("", val)
		case map[string]interface{}:
			result[i] = r.walkMap(val)
		case []interface{}:
			result[i] = r.walkSlice(val)
		default:
			result[i] = v
		}
	}
	return result
}

func (r *Redactor) redactString(key, value string) string {
	// Check allowlist first — skip redaction for explicitly allowed keys
	lowerKey := strings.ToLower(key)
	if _, allowed := r.allowlist[lowerKey]; allowed {
		return value
	}

	sensitiveKeys := r.sensitiveKeys
	if len(sensitiveKeys) == 0 {
		sensitiveKeys = defaultSensitiveKeys
	}

	for _, sk := range sensitiveKeys {
		if strings.Contains(lowerKey, sk) {
			if r.enforcing() {
				return "[REDACTED]"
			}
			log.Warn().Str("key", key).Msg("PII detected in sensitive field")
			return value
		}
	}

	if value == "" || len(r.patterns) == 0 {
		return value
	}

	// Single linear pass to gather character prerequisites so we skip regex
	// execution on values that cannot possibly match built-in PII patterns.
	var digits int
	var hasAt, hasDot, hasDash bool
	for i := 0; i < len(value); i++ {
		c := value[i]
		switch {
		case c >= '0' && c <= '9':
			digits++
		case c == '@':
			hasAt = true
		case c == '.':
			hasDot = true
		case c == '-':
			hasDash = true
		}
	}

	// Check patterns
	for _, pattern := range r.patterns {
		switch pattern {
		case emailRegex:
			if !hasAt || !hasDot {
				continue
			}
		case ipRegex:
			if digits < 4 || !hasDot {
				continue
			}
		case ccRegex:
			if digits < 16 {
				continue
			}
		case ssnRegex:
			if digits < 9 || !hasDash {
				continue
			}
		case phoneRegex:
			if digits < 10 {
				continue
			}
		}
		if pattern.MatchString(value) {
			if r.enforcing() {
				value = pattern.ReplaceAllString(value, "[REDACTED]")
			} else {
				log.Warn().Str("key", key).Str("pattern", pattern.String()).Msg("PII pattern detected")
			}
		}
	}

	return value
}
