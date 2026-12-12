package validation

import (
	"encoding/json"
	"strings"
)

func ExtractStringPath(raw []byte, path string) (string, bool) {
	var data map[string]any
	if err := json.Unmarshal(raw, &data); err != nil {
		return "", false
	}
	return ExtractStringPathFromMap(data, path)
}

// ExtractStringPathFromMap resolves a dot-delimited string field from an
// already-decoded JSON object without re-parsing raw bytes.
func ExtractStringPathFromMap(data map[string]any, path string) (string, bool) {
	if data == nil || path == "" {
		return "", false
	}
	if !strings.Contains(path, ".") {
		value, ok := data[path].(string)
		return value, ok
	}
	var current any = data
	for _, part := range strings.Split(path, ".") {
		obj, ok := current.(map[string]any)
		if !ok {
			return "", false
		}
		next, ok := obj[part]
		if !ok {
			return "", false
		}
		current = next
	}
	value, ok := current.(string)
	return value, ok
}
