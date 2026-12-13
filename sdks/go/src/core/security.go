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
	MaxAttrsDepth       int
	DropOversizedEvents bool
}

func applySecurity(attrs []Attr, cfg SecurityConfig) []Attr {
	out, _ := applySecurityCOW(attrs, cfg, false)
	return out
}

// applySecurityCOW enforces attribute count, sensitive.* redaction,
// MaxFieldBytes, and MaxAttrsDepth limits copy-on-write. When owned is true,
// the top-level attrs slice is already a fresh copy and may be updated in
// place; nested group slices are always treated as unowned until mutated.
func applySecurityCOW(attrs []Attr, cfg SecurityConfig, owned bool) ([]Attr, bool) {
	return applySecurityCOWAtDepth(attrs, cfg, owned, 1)
}

func truncateStringUTF8(s string, maxBytes int) (string, bool) {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s, false
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	if end == 0 {
		end = maxBytes
	}
	return s[:end], true
}

func sanitizeMapDepthAndFields(m map[string]any, cfg SecurityConfig, depth int) (map[string]any, bool) {
	if len(m) == 0 {
		return m, false
	}
	mutated := false
	var out map[string]any
	ensureCopy := func() {
		if !mutated {
			out = make(map[string]any, len(m))
			for k, v := range m {
				out[k] = v
			}
			mutated = true
		}
	}
	for k, v := range m {
		switch val := v.(type) {
		case string:
			if truncated, changed := truncateStringUTF8(val, cfg.MaxFieldBytes); changed {
				ensureCopy()
				out[k] = truncated
			}
		case map[string]any:
			if cfg.MaxAttrsDepth > 0 && depth >= cfg.MaxAttrsDepth {
				ensureCopy()
				delete(out, k)
				continue
			}
			newChild, childMutated := sanitizeMapDepthAndFields(val, cfg, depth+1)
			if childMutated {
				ensureCopy()
				if len(newChild) == 0 {
					delete(out, k)
				} else {
					out[k] = newChild
				}
			}
		}
	}
	if !mutated {
		return m, false
	}
	return out, true
}

func applySecurityCOWAtDepth(attrs []Attr, cfg SecurityConfig, owned bool, depth int) ([]Attr, bool) {
	if len(attrs) == 0 {
		return attrs, false
	}
	mutated := false
	if depth == 1 && cfg.MaxAttrCount > 0 && len(attrs) > cfg.MaxAttrCount {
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
	if cfg.MaxFieldBytes <= 0 && cfg.MaxAttrsDepth <= 0 && !redactSensitive {
		return attrs, mutated
	}
	writeIdx := 0
	droppedAny := false
	for i := range attrs {
		attr := attrs[i]
		// Redact sensitive attrs before the group branch: a group keyed
		// sensitive.* (e.g. MarkSensitive(Group(...))) must be redacted as a
		// whole, otherwise its children are recursed with their own
		// non-sensitive keys and the entire group leaks.
		if redactSensitive && strings.HasPrefix(attr.Key, "sensitive.") {
			if attr.Kind != KindString || attr.Value != redactedValue {
				if !owned {
					out := make([]Attr, len(attrs))
					copy(out, attrs)
					attrs = out
					owned = true
				}
				attr.Value = redactedValue
				attr.Kind = KindString
				mutated = true
			}
			attrs[writeIdx] = attr
			writeIdx++
			continue
		}
		dotDepth := depth
		if strings.Contains(attr.Key, ".") {
			dotDepth = depth + strings.Count(attr.Key, ".")
		}
		if cfg.MaxAttrsDepth > 0 && dotDepth > cfg.MaxAttrsDepth {
			if !owned {
				out := make([]Attr, len(attrs))
				copy(out, attrs)
				attrs = out
				owned = true
			}
			droppedAny = true
			mutated = true
			continue
		}
		if attr.Kind == KindGroup {
			if cfg.MaxAttrsDepth > 0 && dotDepth >= cfg.MaxAttrsDepth {
				if !owned {
					out := make([]Attr, len(attrs))
					copy(out, attrs)
					attrs = out
					owned = true
				}
				droppedAny = true
				mutated = true
				continue
			}
			if children, ok := attr.Value.([]Attr); ok {
				newChildren, childMutated := applySecurityCOWAtDepth(children, cfg, false, dotDepth+1)
				if childMutated {
					if !owned {
						out := make([]Attr, len(attrs))
						copy(out, attrs)
						attrs = out
						owned = true
					}
					attr.Value = newChildren
					mutated = true
				}
			}
			attrs[writeIdx] = attr
			writeIdx++
			continue
		}
		if m, ok := attr.Value.(map[string]any); ok && (cfg.MaxFieldBytes > 0 || cfg.MaxAttrsDepth > 0) {
			if cfg.MaxAttrsDepth > 0 && dotDepth >= cfg.MaxAttrsDepth {
				if !owned {
					out := make([]Attr, len(attrs))
					copy(out, attrs)
					attrs = out
					owned = true
				}
				droppedAny = true
				mutated = true
				continue
			}
			newMap, mapMutated := sanitizeMapDepthAndFields(m, cfg, dotDepth+1)
			if mapMutated {
				if !owned {
					out := make([]Attr, len(attrs))
					copy(out, attrs)
					attrs = out
					owned = true
				}
				attr.Value = newMap
				mutated = true
			}
		}
		if cfg.MaxFieldBytes > 0 {
			if s, ok := attr.Value.(string); ok {
				if truncated, changed := truncateStringUTF8(s, cfg.MaxFieldBytes); changed {
					if !owned {
						out := make([]Attr, len(attrs))
						copy(out, attrs)
						attrs = out
						owned = true
					}
					attr.Value = truncated
					mutated = true
				}
			}
		}
		if owned || writeIdx != i {
			attrs[writeIdx] = attr
		}
		writeIdx++
	}
	if droppedAny {
		attrs = attrs[:writeIdx]
	}
	return attrs, mutated
}
