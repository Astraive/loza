package main

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"strings"
)

const (
	queryCursorVersion = 1
	maxQueryPageLimit  = 1000
)

type queryCursor struct {
	Version     int    `json:"v"`
	Offset      int    `json:"offset"`
	Limit       int    `json:"limit"`
	Fingerprint string `json:"fp"`
}

func queryCursorFingerprint(query string, parameters map[string]QueryValue, scope LQLScope, connection string) (string, error) {
	if len(parameters) == 0 {
		parameters = nil
	}
	canonical := struct {
		Query       string                `json:"query"`
		Parameters  map[string]QueryValue `json:"parameters,omitempty"`
		Collector   string                `json:"collector"`
		Environment string                `json:"environment"`
		Connection  string                `json:"connection"`
	}{
		Query:       strings.TrimSpace(query),
		Parameters:  parameters,
		Collector:   strings.TrimSpace(scope.Collector),
		Environment: strings.TrimSpace(scope.Environment),
		Connection:  strings.TrimSpace(connection),
	}
	raw, err := json.Marshal(canonical)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func encodeQueryCursor(offset, limit int, fingerprint string) (string, error) {
	if offset < 0 || limit <= 0 || limit > maxQueryPageLimit || fingerprint == "" {
		return "", errors.New("invalid cursor state")
	}
	raw, err := json.Marshal(queryCursor{
		Version:     queryCursorVersion,
		Offset:      offset,
		Limit:       limit,
		Fingerprint: fingerprint,
	})
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

func decodeQueryCursor(token, expectedFingerprint string) (queryCursor, error) {
	trimmed := strings.TrimSpace(token)
	if trimmed == "" {
		return queryCursor{}, errors.New("cursor is empty")
	}
	raw, err := base64.RawURLEncoding.DecodeString(trimmed)
	if err != nil {
		return queryCursor{}, errors.New("invalid cursor encoding")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var cursor queryCursor
	if err := dec.Decode(&cursor); err != nil {
		return queryCursor{}, errors.New("invalid cursor payload")
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return queryCursor{}, errors.New("invalid cursor payload")
	}
	if cursor.Version != queryCursorVersion {
		return queryCursor{}, errors.New("unsupported cursor version")
	}
	if cursor.Offset < 0 {
		return queryCursor{}, errors.New("invalid cursor offset")
	}
	if cursor.Limit <= 0 || cursor.Limit > maxQueryPageLimit {
		return queryCursor{}, errors.New("invalid cursor limit")
	}
	if len(cursor.Fingerprint) == 0 || len(cursor.Fingerprint) != len(expectedFingerprint) ||
		subtle.ConstantTimeCompare([]byte(cursor.Fingerprint), []byte(expectedFingerprint)) != 1 {
		return queryCursor{}, errors.New("cursor does not match query, parameters, or scope")
	}
	return cursor, nil
}
