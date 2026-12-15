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
func ExtractStringPathFromMap(payload map[string]any, path string) (string, bool) {
	if payload == nil || path == "" {
		return "", false
	}
	if !strings.ContainsRune(path, '.') {
		value, ok := payload[path].(string)
		return value, ok
	}
	var current any = payload
	for {
		idx := strings.IndexByte(path, '.')
		var part string
		if idx >= 0 {
			part = path[:idx]
			path = path[idx+1:]
		} else {
			part = path
		}
		obj, ok := current.(map[string]any)
		if !ok {
			return "", false
		}
		next, ok := obj[part]
		if !ok {
			return "", false
		}
		current = next
		if idx < 0 {
			break
		}
	}
	value, ok := current.(string)
	return value, ok
}
