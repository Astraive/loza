package validation

import (
	"bytes"
	"encoding/json"
)

func IsJSONObject(raw []byte) bool {
	raw = bytes.TrimSpace(raw)
	return len(raw) > 1 && raw[0] == '{' && json.Valid(raw)
}

// DecodeJSONObject validates that raw is a JSON object and decodes it once into
// a non-nil map[string]any.
func DecodeJSONObject(raw []byte) (map[string]any, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) < 2 || trimmed[0] != '{' {
		return nil, false
	}
	var payload map[string]any
	if err := json.Unmarshal(trimmed, &payload); err != nil || payload == nil {
		return nil, false
	}
	return payload, true
}
