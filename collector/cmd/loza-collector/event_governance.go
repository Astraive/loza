package main

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	publichttp "github.com/astraive/loza/collector/server/http"
	speccontract "github.com/astraive/loza/spec/generated/go/contract"
)

var secretValuePattern = regexp.MustCompile(`(?i)(bearer\s+[a-z0-9._~+/=-]{12,}|sk-[a-z0-9]{16,}|-----BEGIN [A-Z ]*PRIVATE KEY-----)`)

type governanceError struct {
	Code      string
	Message   string
	Retryable bool
}

func (e governanceError) Error() string { return e.Message }

func (s *collectorState) prepareEvent(ctx context.Context, raw []byte) ([]byte, *governanceError) {
	if s.limitsEnabled() && s.config().maxEventBytes > 0 && int64(len(raw)) > s.config().maxEventBytes {
		return raw, &governanceError{
			Code:    "event_too_large",
			Message: fmt.Sprintf("event exceeds max_event_bytes (%d > %d)", len(raw), s.config().maxEventBytes),
		}
	}

	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		return raw, &governanceError{Code: "invalid_json", Message: err.Error()}
	}
	// json.Unmarshal succeeds on `null` but leaves the map nil. Governance
	// processors below write into payload, which would panic on a nil map.
	if payload == nil {
		payload = map[string]any{}
	}

	next, dirty, gerr := s.prepareEventMap(ctx, raw, payload)
	if gerr != nil {
		return raw, gerr
	}
	if !dirty {
		return next, nil
	}
	marshaled, err := json.Marshal(payload)
	if err != nil {
		return raw, &governanceError{Code: "event_rewrite_failed", Message: err.Error(), Retryable: true}
	}
	return marshaled, nil
}

// prepareEventMap enforces payload limits, normalizes aliases, applies bound
// identity, runs collector-level redaction, and stamps authorized collector
// ownership in place on payload. It returns the latest JSON bytes, a dirty flag
// indicating whether payload has unmarshaled mutations, and any governance error.
func (s *collectorState) prepareEventMap(ctx context.Context, raw []byte, payload map[string]any) ([]byte, bool, *governanceError) {
	if s.limitsEnabled() && s.config().maxEventBytes > 0 && int64(len(raw)) > s.config().maxEventBytes {
		return raw, false, &governanceError{
			Code:    "event_too_large",
			Message: fmt.Sprintf("event exceeds max_event_bytes (%d > %d)", len(raw), s.config().maxEventBytes),
		}
	}

	if err := s.enforcePayloadLimits(payload); err != nil {
		return raw, false, err
	}

	modified := normalizeCanonicalAliases(payload)
	if s.applyIdentity(payload) {
		modified = true
	}
	if s.applyCollectorRedaction(payload) {
		modified = true
	}
	if ctx != nil {
		if scope, ok := publichttp.AuthorizedCollectorFromContext(ctx); ok && strings.TrimSpace(scope.Name) != "" {
			stamped, gerr := stampAuthorizedOwnership(payload, scope)
			if gerr != nil {
				return raw, false, gerr
			}
			if stamped {
				modified = true
			}
		}
	}
	if !modified {
		return raw, false, nil
	}
	if s.limitsEnabled() && s.config().maxEventBytes > 0 {
		next, err := json.Marshal(payload)
		if err != nil {
			return raw, false, &governanceError{Code: "event_rewrite_failed", Message: err.Error(), Retryable: true}
		}
		if int64(len(next)) > s.config().maxEventBytes {
			return raw, false, &governanceError{
				Code:    "event_too_large_after_governance",
				Message: fmt.Sprintf("event exceeds max_event_bytes after collector governance (%d > %d)", len(next), s.config().maxEventBytes),
			}
		}
		return next, false, nil
	}
	return raw, true, nil
}

func normalizeCanonicalAliases(payload map[string]any) bool {
	return speccontract.NormalizeEventAliasesMap(payload)
}

func (s *collectorState) enforcePayloadLimits(payload map[string]any) *governanceError {
	if !s.limitsEnabled() {
		return nil
	}
	cfg := s.config()
	if cfg.maxAttrCount <= 0 && cfg.maxAttrDepth <= 0 && cfg.maxStringLength <= 0 {
		return nil
	}
	var stackBuf [16]payloadPathStep
	scan := payloadLimitsScan{
		maxStringLength: cfg.maxStringLength,
	}
	scanPayloadLimits(payload, 1, stackBuf[:0], &scan)

	if cfg.maxAttrCount > 0 && scan.fieldCount > cfg.maxAttrCount {
		return &governanceError{
			Code:    "attr_count_exceeded",
			Message: fmt.Sprintf("event field count exceeds max_attr_count (%d > %d)", scan.fieldCount, cfg.maxAttrCount),
		}
	}
	if cfg.maxAttrDepth > 0 && scan.maxDepth > cfg.maxAttrDepth {
		return &governanceError{
			Code:    "attr_depth_exceeded",
			Message: fmt.Sprintf("event depth exceeds max_attr_depth (%d > %d)", scan.maxDepth, cfg.maxAttrDepth),
		}
	}
	if cfg.maxStringLength > 0 && scan.longStringFound {
		return &governanceError{
			Code:    "string_too_long",
			Message: fmt.Sprintf("field %s exceeds max_string_length (%d > %d)", scan.longStringPath, scan.longStringLen, cfg.maxStringLength),
		}
	}
	return nil
}

func (s *collectorState) applyIdentity(payload map[string]any) bool {
	if !s.identityEnabled() {
		return false
	}
	if !s.config().authIdentityWins || s.config().allowPayloadIdentity {
		return false
	}

	modified := false
	if s.config().boundServiceName != "" {
		payload["service"] = s.config().boundServiceName
		serviceObj := objectAt(payload, "service_identity")
		serviceObj["name"] = s.config().boundServiceName
		modified = true
		if s.config().boundServiceVersion != "" {
			serviceObj["version"] = s.config().boundServiceVersion
		}
	}
	if s.config().boundEnvironment != "" || s.config().boundRegion != "" {
		deployment := objectAt(payload, "deployment")
		if s.config().boundEnvironment != "" {
			deployment["environment"] = s.config().boundEnvironment
		}
		if s.config().boundRegion != "" {
			deployment["region"] = s.config().boundRegion
		}
		modified = true
	}
	if s.config().boundTenantID != "" {
		objectAt(payload, "tenant")["id"] = s.config().boundTenantID
		modified = true
	}
	if s.config().boundWorkspaceID != "" {
		payload["workspace"] = map[string]any{"id": s.config().boundWorkspaceID}
		modified = true
	}
	if s.config().boundOrganizationID != "" {
		payload["organization"] = map[string]any{"id": s.config().boundOrganizationID}
		modified = true
	}
	return modified
}

func (s *collectorState) applyCollectorRedaction(payload map[string]any) bool {
	if !s.redactionEnabled() {
		return false
	}
	mode := strings.ToLower(strings.TrimSpace(s.config().privacyMode))
	if mode == "off" || (!s.config().collectorRedaction && !s.config().emergencyRedaction) {
		return false
	}
	blocked := s.config().privacyBlocklistSet()
	if len(blocked) == 0 && !s.config().secretScan {
		return false
	}
	return redactObject(payload, blocked, s.config().secretScan)
}

func normalizePrivacyBlocklist(keys []string) map[string]struct{} {
	if len(keys) == 0 {
		return nil
	}
	blocked := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		blocked[normalizeSensitiveKey(key)] = struct{}{}
	}
	return blocked
}

func (c collectorConfig) privacyBlocklistSet() map[string]struct{} {
	if c.normalizedPrivacyBlocklist != nil {
		return c.normalizedPrivacyBlocklist
	}
	return normalizePrivacyBlocklist(c.privacyBlocklist)
}

func redactObject(value any, blocked map[string]struct{}, scanSecrets bool) bool {
	modified := false
	switch typed := value.(type) {
	case map[string]any:
		for key, child := range typed {
			if _, ok := blocked[normalizeSensitiveKey(key)]; ok {
				typed[key] = "[REDACTED]"
				modified = true
				continue
			}
			if scanSecrets {
				if text, ok := child.(string); ok && secretValuePattern.MatchString(text) {
					typed[key] = "[REDACTED]"
					modified = true
					continue
				}
			}
			if redactObject(child, blocked, scanSecrets) {
				modified = true
			}
		}
	case []any:
		for i, child := range typed {
			if scanSecrets {
				if text, ok := child.(string); ok && secretValuePattern.MatchString(text) {
					typed[i] = "[REDACTED]"
					modified = true
					continue
				}
			}
			if redactObject(child, blocked, scanSecrets) {
				modified = true
			}
		}
	}
	return modified
}

func normalizeSensitiveKey(key string) string {
	key = strings.ToLower(strings.TrimSpace(key))
	key = strings.ReplaceAll(key, "-", "_")
	key = strings.ReplaceAll(key, ".", "_")
	return key
}

func objectAt(payload map[string]any, key string) map[string]any {
	if existing, ok := payload[key].(map[string]any); ok {
		return existing
	}
	next := map[string]any{}
	payload[key] = next
	return next
}

type payloadPathStep struct {
	key     string
	index   int
	isIndex bool
}

type payloadLimitsScan struct {
	maxStringLength int
	fieldCount      int
	maxDepth        int
	longStringFound bool
	longStringPath  string
	longStringLen   int
}

func scanPayloadLimits(value any, depth int, path []payloadPathStep, scan *payloadLimitsScan) {
	if depth > scan.maxDepth {
		scan.maxDepth = depth
	}
	switch typed := value.(type) {
	case map[string]any:
		scan.fieldCount += len(typed)
		for key, child := range typed {
			nextPath := path
			if scan.maxStringLength > 0 && !scan.longStringFound {
				nextPath = append(path, payloadPathStep{key: key})
			}
			scanPayloadLimits(child, depth+1, nextPath, scan)
		}
	case []any:
		for i, child := range typed {
			nextPath := path
			if scan.maxStringLength > 0 && !scan.longStringFound {
				nextPath = append(path, payloadPathStep{index: i, isIndex: true})
			}
			scanPayloadLimits(child, depth+1, nextPath, scan)
		}
	case string:
		if scan.maxStringLength > 0 && !scan.longStringFound && len(typed) > scan.maxStringLength {
			scan.longStringFound = true
			scan.longStringPath = formatPayloadPath(path)
			scan.longStringLen = len(typed)
		}
	}
}

func formatPayloadPath(steps []payloadPathStep) string {
	if len(steps) == 0 {
		return "<root>"
	}
	var b strings.Builder
	for i, step := range steps {
		if step.isIndex {
			fmt.Fprintf(&b, "[%d]", step.index)
			continue
		}
		if i > 0 {
			b.WriteByte('.')
		}
		b.WriteString(step.key)
	}
	return b.String()
}
