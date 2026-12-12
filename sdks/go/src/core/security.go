package core

import (
	"strings"
	"unicode/utf8"
)

// SecurityConfig controls event-size and sensitive-data limits.
type SecurityConfig struct {
	RedactByDefault     bool
	AllowPII            bool
	MaxFieldBytes       int
	MaxEventBytes       int
	MaxAttrCount        int
	DropOversizedEvents bool
}

func applySecurity(attrs []Attr, cfg SecurityConfig) []Attr {
	out, _ := applySecurityCOW(attrs, cfg, false)
	return out
}

// applySecurityCOW enforces attribute count, sensitive.* redaction, and
// MaxFieldBytes limits copy-on-write. When owned is true, the top-level attrs
// slice is already a fresh copy and may be updated in place; nested group
// slices are always treated as unowned until mutated.
func applySecurityCOW(attrs []Attr, cfg SecurityConfig, owned bool) ([]Attr, bool) {
	if len(attrs) == 0 {
		return attrs, false
	}
	mutated := false
	if cfg.MaxAttrCount > 0 && len(attrs) > cfg.MaxAttrCount {
		if owned {
			attrs = append(attrs[:cfg.MaxAttrCount], Bool("_truncated", true))
		} else {
			out := make([]Attr, cfg.MaxAttrCount+1)
			copy(out, attrs[:cfg.MaxAttrCount])
			out[cfg.MaxAttrCount] = Bool("_truncated", true)
			attrs = out
			owned = true
		}
		mutated = true
	}
	redactSensitive := cfg.RedactByDefault && !cfg.AllowPII
	if cfg.MaxFieldBytes <= 0 && !redactSensitive {
		return attrs, mutated
	}
	for i := range attrs {
		// Redact sensitive attrs before the group branch: a group keyed
		// sensitive.* (e.g. MarkSensitive(Group(...))) must be redacted as a
		// whole, otherwise its children are recursed with their own
		// non-sensitive keys and the entire group leaks.
		if redactSensitive && strings.HasPrefix(attrs[i].Key, "sensitive.") {
			if attrs[i].Kind != KindString || attrs[i].Value != redactedValue {
				if !owned {
					out := make([]Attr, len(attrs))
					copy(out, attrs)
					attrs = out
					owned = true
				}
				attrs[i].Value = redactedValue
				attrs[i].Kind = KindString
				mutated = true
			}
			continue
		}
		if attrs[i].Kind == KindGroup {
			if children, ok := attrs[i].Value.([]Attr); ok {
				newChildren, childMutated := applySecurityCOW(children, cfg, false)
				if childMutated {
					if !owned {
						out := make([]Attr, len(attrs))
						copy(out, attrs)
						attrs = out
						owned = true
					}
					attrs[i].Value = newChildren
					mutated = true
				}
			}
			continue
		}
		if cfg.MaxFieldBytes > 0 {
			if s, ok := attrs[i].Value.(string); ok && len(s) > cfg.MaxFieldBytes {
				// Truncate at the nearest valid UTF-8 rune boundary to avoid corrupting multi-byte characters
				end := cfg.MaxFieldBytes
				for end > 0 && !utf8.RuneStart(s[end]) {
					end--
				}
				if end == 0 {
					end = cfg.MaxFieldBytes // fallback: truncate at byte boundary
				}
				if !owned {
					out := make([]Attr, len(attrs))
					copy(out, attrs)
					attrs = out
					owned = true
				}
				attrs[i].Value = s[:end]
				mutated = true
			}
		}
	}
	return attrs, mutated
}
