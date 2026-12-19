package main

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
)

func TestQueryCursorRoundTripAndMismatchRejection(t *testing.T) {
	scope := LQLScope{Collector: "acme", Environment: "prod"}
	params := map[string]QueryValue{
		"level": {Type: "string", Value: "error"},
	}
	fp, err := queryCursorFingerprint("from events | where level == $level", params, scope, "analytics")
	if err != nil {
		t.Fatalf("fingerprint: %v", err)
	}
	token, err := encodeQueryCursor(200, 100, fp)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	decoded, err := decodeQueryCursor(token, fp)
	if err != nil {
		t.Fatalf("decode valid cursor: %v", err)
	}
	if decoded.Offset != 200 || decoded.Limit != 100 || decoded.Fingerprint != fp {
		t.Fatalf("unexpected decoded cursor: %+v", decoded)
	}

	// Empty vs nil parameter maps must produce identical fingerprints.
	fpNil, err := queryCursorFingerprint("from events", nil, scope, "analytics")
	if err != nil {
		t.Fatalf("fingerprint nil: %v", err)
	}
	fpEmpty, err := queryCursorFingerprint("from events", map[string]QueryValue{}, scope, "analytics")
	if err != nil {
		t.Fatalf("fingerprint empty: %v", err)
	}
	if fpNil != fpEmpty {
		t.Fatalf("nil and empty parameters produced different fingerprints: %q vs %q", fpNil, fpEmpty)
	}

	// Different query, parameters, collector, environment, or connection must fail.
	mismatchCases := []struct {
		name   string
		query  string
		params map[string]QueryValue
		scope  LQLScope
		conn   string
	}{
		{"different query", "from events", params, scope, "analytics"},
		{"different param", "from events | where level == $level", map[string]QueryValue{"level": {Type: "string", Value: "warn"}}, scope, "analytics"},
		{"different collector", "from events | where level == $level", params, LQLScope{Collector: "other", Environment: "prod"}, "analytics"},
		{"different environment", "from events | where level == $level", params, LQLScope{Collector: "acme", Environment: "staging"}, "analytics"},
		{"different connection", "from events | where level == $level", params, scope, "archive"},
	}
	for _, tc := range mismatchCases {
		t.Run(tc.name, func(t *testing.T) {
			otherFP, err := queryCursorFingerprint(tc.query, tc.params, tc.scope, tc.conn)
			if err != nil {
				t.Fatalf("fingerprint: %v", err)
			}
			if _, err := decodeQueryCursor(token, otherFP); err == nil {
				t.Fatalf("expected cursor mismatch error for %s", tc.name)
			}
		})
	}
}

func TestDecodeQueryCursorRejectsTamperedTokens(t *testing.T) {
	fp, _ := queryCursorFingerprint("from events", nil, LQLScope{Collector: "acme", Environment: "prod"}, "analytics")

	makeToken := func(v any) string {
		raw, _ := json.Marshal(v)
		return base64.RawURLEncoding.EncodeToString(raw)
	}

	badTokens := []struct {
		name  string
		token string
	}{
		{"empty", ""},
		{"invalid base64", "%%%not-base64%%%"},
		{"invalid json", base64.RawURLEncoding.EncodeToString([]byte("{bad"))},
		{"unknown field", makeToken(map[string]any{"v": 1, "offset": 10, "limit": 10, "fp": fp, "extra": true})},
		{"wrong version", makeToken(queryCursor{Version: 2, Offset: 10, Limit: 10, Fingerprint: fp})},
		{"negative offset", makeToken(queryCursor{Version: 1, Offset: -1, Limit: 10, Fingerprint: fp})},
		{"zero limit", makeToken(queryCursor{Version: 1, Offset: 10, Limit: 0, Fingerprint: fp})},
		{"limit over 1000", makeToken(queryCursor{Version: 1, Offset: 10, Limit: 1001, Fingerprint: fp})},
		{"tampered fingerprint", makeToken(queryCursor{Version: 1, Offset: 10, Limit: 10, Fingerprint: strings.Repeat("0", len(fp))})},
	}

	for _, tc := range badTokens {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := decodeQueryCursor(tc.token, fp); err == nil {
				t.Fatalf("expected error for tampered token %q (%s)", tc.token, tc.name)
			}
		})
	}
}
