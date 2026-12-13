package core

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
)

// Redactor scrubs sensitive values from an event before encoding.
type Redactor interface {
	// Redact examines key and value. It returns the (possibly modified) value
	// and whether to keep the field. Return keep=false to drop the field entirely.
	Redact(key string, value any) (newValue any, keep bool)
}

const redactedValue = "[REDACTED]"

type noRedactionMarker struct{}

var noRedaction = &noRedactionMarker{}

// defaultSensitiveKeys is the safety-net list of obviously sensitive keys.
// The collector owns the real PII policy (email, phone, SSN, IP, regex, etc.).
var defaultSensitiveKeys = []string{
	"password", "passwd", "pwd", "secret", "token", "access_token",
	"refresh_token", "api_key", "apikey", "auth", "authorization",
	"credential", "private_key", "client_secret",
}

func splitKeySegments(key string) []string {
	lower := strings.ToLower(key)
	return strings.FieldsFunc(lower, func(r rune) bool {
		return r == '_' || r == '.' || r == '-'
	})
}

func containsSegmentRun(haystack, needle []string) bool {
	if len(needle) == 0 || len(needle) > len(haystack) {
		return false
	}
	for i := 0; i <= len(haystack)-len(needle); i++ {
		matched := true
		for j := range needle {
			if haystack[i+j] != needle[j] {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}

func compileWantedSegments(keys []string) [][]string {
	wanted := make([][]string, 0, len(keys))
	for _, k := range keys {
		if segs := splitKeySegments(k); len(segs) > 0 {
			wanted = append(wanted, segs)
		}
	}
	return wanted
}

func matchesKey(key string, wanted [][]string) bool {
	keySegments := splitKeySegments(key)
	if len(keySegments) == 0 {
		return false
	}
	for _, term := range wanted {
		if containsSegmentRun(keySegments, term) {
			return true
		}
	}
	return false
}

// keyRedactor replaces the value of matching keys with [REDACTED].
type keyRedactor struct{ wanted [][]string }

func (r *keyRedactor) Redact(key string, _ any) (any, bool) {
	if matchesKey(key, r.wanted) {
		return redactedValue, true
	}
	return noRedaction, true
}

// DefaultRedactor returns a Redactor that replaces common sensitive keys.
func DefaultRedactor() Redactor {
	return RedactKeys(defaultSensitiveKeys...)
}

// RedactKeys returns a Redactor that replaces values for the given keys.
func RedactKeys(keys ...string) Redactor {
	return &keyRedactor{wanted: compileWantedSegments(keys)}
}

const hashSecretEnv = "LOZA_HASH_SECRET"

// ephemeralHashKey is the process-wide secret used by HashKeys when no explicit
// secret or LOZA_HASH_SECRET is supplied. A keyed MAC is required here: a bare
// SHA-256 digest of a low-entropy value (email, SSN, user ID) can be reversed
// with a dictionary or rainbow table, exposing the original PII to anyone
// holding the logs.
var ephemeralHashKey = newEphemeralHashKey()

func newEphemeralHashKey() []byte {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		panic("core: cannot generate redaction hash key: " + err.Error())
	}
	return key
}

func resolveHashKey(explicit []byte) []byte {
	if len(explicit) > 0 {
		return explicit
	}
	if configured := os.Getenv(hashSecretEnv); configured != "" {
		return []byte(configured)
	}
	return ephemeralHashKey
}

// hashRedactor replaces values of matching keys with a keyed HMAC-SHA256 digest.
type hashRedactor struct {
	wanted [][]string
	key    []byte
}

func (r *hashRedactor) Redact(key string, value any) (any, bool) {
	if !matchesKey(key, r.wanted) {
		return noRedaction, true
	}
	mac := hmac.New(sha256.New, resolveHashKey(r.key))
	_, _ = fmt.Fprintf(mac, "%v", value)
	return fmt.Sprintf("%x", mac.Sum(nil)), true
}

// HashKeys returns a Redactor that replaces values for the given keys with a
// keyed HMAC-SHA256 raw lowercase hex digest. When LOZA_HASH_SECRET is set, its
// value is used as the MAC key; otherwise a 32-byte random per-process key is
// used. Use HashKeysWithSecret to supply an explicit secret in code.
func HashKeys(keys ...string) Redactor {
	return HashKeysWithSecret(nil, keys...)
}

// HashKeysWithSecret returns a Redactor like HashKeys that uses secret as the
// MAC key. Reusing the same secret produces the same digest for a given value,
// while an attacker without the secret cannot dictionary-attack the output.
// An empty secret falls back to LOZA_HASH_SECRET or the per-process ephemeral key.
func HashKeysWithSecret(secret []byte, keys ...string) Redactor {
	var key []byte
	if len(secret) > 0 {
		key = append([]byte(nil), secret...)
	}
	return &hashRedactor{wanted: compileWantedSegments(keys), key: key}
}

// maskRedactor partially masks values for configured keys.
type maskRedactor struct{ wanted [][]string }

func (r *maskRedactor) Redact(key string, value any) (any, bool) {
	if !matchesKey(key, r.wanted) {
		return noRedaction, true
	}
	runes := []rune(fmt.Sprintf("%v", value))
	if len(runes) <= 4 {
		return "****", true
	}
	return string(runes[:2]) + strings.Repeat("*", len(runes)-4) + string(runes[len(runes)-2:]), true
}

// MaskKeys returns a Redactor that partially masks values for given keys.
func MaskKeys(keys ...string) Redactor {
	return &maskRedactor{wanted: compileWantedSegments(keys)}
}

// dropRedactor drops fields with matching keys entirely.
type dropRedactor struct{ wanted [][]string }

func (r *dropRedactor) Redact(key string, _ any) (any, bool) {
	if matchesKey(key, r.wanted) {
		return nil, false // keep=false drops the field
	}
	return noRedaction, true
}

// DropKeys returns a Redactor that removes fields with the given keys.
func DropKeys(keys ...string) Redactor {
	return &dropRedactor{wanted: compileWantedSegments(keys)}
}

// compositeRedactor applies multiple Redactors in order, stopping at first match.
type compositeRedactor struct{ redactors []Redactor }

func (c *compositeRedactor) Redact(key string, value any) (any, bool) {
	for _, r := range c.redactors {
		newVal, keep := r.Redact(key, value)
		if !keep {
			return nil, false
		}
		if newVal != noRedaction {
			return newVal, true
		}
	}
	return value, true
}

// ComposeRedactors combines multiple redactors; the first match wins.
func ComposeRedactors(redactors ...Redactor) Redactor {
	filtered := make([]Redactor, 0, len(redactors))
	for _, r := range redactors {
		if r != nil {
			filtered = append(filtered, r)
		}
	}
	return &compositeRedactor{redactors: filtered}
}

// applyRedactor walks event attrs and applies the redactor without mutating
// the input slice.
func applyRedactor(attrs []Attr, r Redactor) []Attr {
	out, _ := applyRedactorCOW(attrs, r)
	return out
}

// applyRedactorCOW walks attrs and applies r copy-on-write. It allocates a new
// slice only on the first drop or modification, returning (attrs, false) with
// zero allocations when no rule matches.
func applyRedactorCOW(attrs []Attr, r Redactor) ([]Attr, bool) {
	if r == nil || len(attrs) == 0 {
		return attrs, false
	}
	var out []Attr
	mutated := false
	for i := range attrs {
		a := attrs[i]
		if a.Kind == KindGroup {
			if children, ok := a.Value.([]Attr); ok {
				newChildren, childMutated := applyRedactorCOW(children, r)
				if childMutated {
					if !mutated {
						out = make([]Attr, i, len(attrs))
						copy(out, attrs[:i])
						mutated = true
					}
					a.Value = newChildren
				}
			}
			if mutated {
				out = append(out, a)
			}
			continue
		}
		newVal, keep := r.Redact(a.Key, a.Value)
		if !keep {
			if !mutated {
				out = make([]Attr, i, len(attrs)-1)
				copy(out, attrs[:i])
				mutated = true
			}
			continue
		}
		if newVal != noRedaction {
			_, isStr := newVal.(string)
			changed := !sameScalarValue(a.Value, newVal) || (isStr && a.Kind != KindString)
			if changed {
				if !mutated {
					out = make([]Attr, i, len(attrs))
					copy(out, attrs[:i])
					mutated = true
				}
				a.Value = newVal
				if isStr {
					a.Kind = KindString
				}
			}
		}
		if mutated {
			out = append(out, a)
		}
	}
	if !mutated {
		return attrs, false
	}
	return out, true
}

func sameScalarValue(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	switch av := a.(type) {
	case string:
		bv, ok := b.(string)
		return ok && av == bv
	case int:
		bv, ok := b.(int)
		return ok && av == bv
	case int64:
		bv, ok := b.(int64)
		return ok && av == bv
	case uint64:
		bv, ok := b.(uint64)
		return ok && av == bv
	case float64:
		bv, ok := b.(float64)
		return ok && av == bv
	case bool:
		bv, ok := b.(bool)
		return ok && av == bv
	}
	return false
}

// patternRedactor matches keys against regex patterns and replaces values.
type patternRedactor struct {
	patterns []*regexp.Regexp
}

func (r *patternRedactor) Redact(key string, _ any) (any, bool) {
	for _, p := range r.patterns {
		if p.MatchString(key) {
			return redactedValue, true
		}
	}
	return noRedaction, true
}

// valuePatternRedactor matches string values against regex patterns and replaces them.
type valuePatternRedactor struct {
	patterns []*regexp.Regexp
}

func (r *valuePatternRedactor) Redact(_ string, value any) (any, bool) {
	s, ok := value.(string)
	if !ok {
		return noRedaction, true
	}
	for _, p := range r.patterns {
		if p.MatchString(s) {
			return redactedValue, true
		}
	}
	return noRedaction, true
}

// compileKeyPatterns compiles the given key patterns case-insensitively. Invalid
// patterns are skipped and reported in the returned error so that callers can
// surface bad configuration instead of panicking at setup time.
func compileKeyPatterns(patterns []string) ([]*regexp.Regexp, error) {
	compiled := make([]*regexp.Regexp, 0, len(patterns))
	var errs []error
	for _, p := range patterns {
		re, err := regexp.Compile(`(?i)` + p)
		if err != nil {
			errs = append(errs, fmt.Errorf("loza: invalid redaction key pattern %q: %w", p, err))
			continue
		}
		compiled = append(compiled, re)
	}
	return compiled, errors.Join(errs...)
}

// compileValuePatterns compiles the given string value patterns case-sensitively.
func compileValuePatterns(patterns []string) ([]*regexp.Regexp, error) {
	compiled := make([]*regexp.Regexp, 0, len(patterns))
	var errs []error
	for _, p := range patterns {
		re, err := regexp.Compile(p)
		if err != nil {
			errs = append(errs, fmt.Errorf("loza: invalid redaction value pattern %q: %w", p, err))
			continue
		}
		compiled = append(compiled, re)
	}
	return compiled, errors.Join(errs...)
}

// TryRedactKeyPatterns returns a Redactor that replaces values for keys matching
// any of the given case-insensitive regex patterns, returning an error if any
// pattern fails to compile.
func TryRedactKeyPatterns(patterns ...string) (Redactor, error) {
	compiled, err := compileKeyPatterns(patterns)
	if err != nil {
		return nil, err
	}
	return &patternRedactor{patterns: compiled}, nil
}

// RedactKeyPatterns returns a Redactor that replaces values for keys matching
// any of the given case-insensitive regex patterns. Invalid patterns are
// reported to stderr and skipped. Use TryRedactKeyPatterns to receive the error.
func RedactKeyPatterns(patterns ...string) Redactor {
	compiled, err := compileKeyPatterns(patterns)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[loza] %v; skipping invalid redaction key pattern(s)\n", err)
	}
	return &patternRedactor{patterns: compiled}
}

// TryRedactValuePatterns returns a Redactor that replaces string values matching
// any of the given case-sensitive regex patterns, returning an error if any
// pattern fails to compile.
func TryRedactValuePatterns(patterns ...string) (Redactor, error) {
	compiled, err := compileValuePatterns(patterns)
	if err != nil {
		return nil, err
	}
	return &valuePatternRedactor{patterns: compiled}, nil
}

// RedactValuePatterns returns a Redactor that replaces string values matching
// any of the given case-sensitive regex patterns. Invalid patterns are reported
// to stderr and skipped. Use TryRedactValuePatterns to receive the error.
func RedactValuePatterns(patterns ...string) Redactor {
	compiled, err := compileValuePatterns(patterns)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[loza] %v; skipping invalid redaction value pattern(s)\n", err)
	}
	return &valuePatternRedactor{patterns: compiled}
}

// TryRedactPatterns is like RedactPatterns but returns an error when any
// pattern is invalid instead of warning and skipping it.
//
// Deprecated: Use TryRedactKeyPatterns or TryRedactValuePatterns instead.
func TryRedactPatterns(patterns ...string) (Redactor, error) {
	return TryRedactKeyPatterns(patterns...)
}

// RedactPatterns returns a Redactor that replaces values for keys matching
// any of the given regex patterns (case-insensitive). Invalid patterns are
// reported to stderr and skipped so bad configuration cannot crash the
// process.
//
// Deprecated: Use RedactKeyPatterns or RedactValuePatterns instead.
func RedactPatterns(patterns ...string) Redactor {
	return RedactKeyPatterns(patterns...)
}
