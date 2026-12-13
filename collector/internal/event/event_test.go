package event

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestErrorInfoJSONRetriableAndRetryableAlias(t *testing.T) {
	t.Run("marshals canonical retriable key", func(t *testing.T) {
		info := ErrorInfo{
			Type:      "TimeoutError",
			Message:   "upstream timed out",
			Code:      "ETIMEDOUT",
			Retriable: true,
			Cause:     "tcp dial timeout",
			Stack:     "stack trace",
		}
		raw, err := json.Marshal(info)
		if err != nil {
			t.Fatalf("marshal ErrorInfo: %v", err)
		}
		got := string(raw)
		if !strings.Contains(got, `"retriable":true`) {
			t.Fatalf("expected canonical retriable key in %s", got)
		}
		if strings.Contains(got, `"retryable"`) {
			t.Fatalf("did not expect legacy retryable key in %s", got)
		}
	})

	t.Run("unmarshals canonical retriable key", func(t *testing.T) {
		var info ErrorInfo
		if err := json.Unmarshal([]byte(`{"type":"Err","message":"boom","code":"E1","retriable":true,"cause":"root","stack":"s"}`), &info); err != nil {
			t.Fatalf("unmarshal canonical: %v", err)
		}
		if !info.Retriable || info.Code != "E1" || info.Cause != "root" || info.Stack != "s" {
			t.Fatalf("unexpected decoded ErrorInfo: %+v", info)
		}
	})

	t.Run("unmarshals legacy retryable alias", func(t *testing.T) {
		var info ErrorInfo
		if err := json.Unmarshal([]byte(`{"type":"Err","message":"boom","retryable":true}`), &info); err != nil {
			t.Fatalf("unmarshal legacy alias: %v", err)
		}
		if !info.Retriable {
			t.Fatalf("expected Retriable=true from legacy retryable alias, got %+v", info)
		}
	})

	t.Run("canonical retriable takes precedence over retryable alias", func(t *testing.T) {
		var info ErrorInfo
		if err := json.Unmarshal([]byte(`{"type":"Err","message":"boom","retriable":false,"retryable":true}`), &info); err != nil {
			t.Fatalf("unmarshal mixed: %v", err)
		}
		if info.Retriable {
			t.Fatalf("expected canonical retriable=false to take precedence over retryable=true, got %+v", info)
		}
	})
}
