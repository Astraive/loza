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
	return s.prepareEventWithConfig(ctx, raw, s.config())
}

func (s *collectorState) prepareEventWithConfig(ctx context.Context, raw []byte, cfg *collectorConfig) ([]byte, *governanceError) {
	limitsOn := cfg.limitsEnabled()
	if limitsOn && cfg.maxEventBytes > 0 && int64(len(raw)) > cfg.maxEventBytes {
		return raw, &governanceError{
			Code:    "event_too_large",
			Message: fmt.Sprintf("event exceeds max_event_bytes (%d > %d)", len(raw), cfg.maxEventBytes),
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

	if err := enforcePayloadLimitsWithConfig(payload, cfg, limitsOn); err != nil {
		return raw, err
	}

	modified := normalizeCanonicalAliases(payload)
	if applyIdentityWithConfig(payload, cfg) {
		modified = true
	}
	if applyCollectorRedactionWithConfig(payload, cfg) {
		modified = true
	}
	if ctx != nil {
		if scope, ok := publichttp.AuthorizedCollectorFromContext(ctx); ok && strings.TrimSpace(scope.Name) != "" {
			stamped, gerr := stampAuthorizedOwnership(payload, scope)
			if gerr != nil {
				return raw, gerr
			}
			if stamped {
				modified = true
			}
		}
	}
	if !modified {
		return raw, nil
	}
	next, err := json.Marshal(payload)
	if err != nil {
		return raw, &governanceError{Code: "event_rewrite_failed", Message: err.Error(), Retryable: true}
	}
	if limitsOn && cfg.maxEventBytes > 0 && int64(len(next)) > cfg.maxEventBytes {
		return raw, &governanceError{
			Code:    "event_too_large_after_governance",
			Message: fmt.Sprintf("event exceeds max_event_bytes after collector governance (%d > %d)", len(next), cfg.maxEventBytes),
		}
	}
	return next, nil
}

func normalizeCanonicalAliases(payload map[string]any) bool {
	return speccontract.NormalizeEventAliasesMap(payload)
}

func (s *collectorState) enforcePayloadLimits(payload map[string]any) *governanceError {
	cfg := s.config()
	return enforcePayloadLimitsWithConfig(payload, cfg, cfg.limitsEnabled())
}

func enforcePayloadLimitsWithConfig(payload map[string]any, cfg *collectorConfig, limitsOn bool) *governanceError {
	if !limitsOn {
		return nil
	}
	if cfg.maxAttrCount > 0 {
		if count := countFields(payload); count > cfg.maxAttrCount {
			return &governanceError{
				Code:    "attr_count_exceeded",
				Message: fmt.Sprintf("event field count exceeds max_attr_count (%d > %d)", count, cfg.maxAttrCount),
			}
		}
	}
	if cfg.maxAttrDepth > 0 {
		if depth := maxDepth(payload); depth > cfg.maxAttrDepth {
			return &governanceError{
				Code:    "attr_depth_exceeded",
				Message: fmt.Sprintf("event depth exceeds max_attr_depth (%d > %d)", depth, cfg.maxAttrDepth),
			}
		}
	}
	if cfg.maxStringLength > 0 {
		if path, length, ok := firstStringLongerThan(payload, cfg.maxStringLength, ""); ok {
			return &governanceError{
				Code:    "string_too_long",
				Message: fmt.Sprintf("field %s exceeds max_string_length (%d > %d)", path, length, cfg.maxStringLength),
			}
		}
	}
	return nil
}

func (s *collectorState) applyIdentity(payload map[string]any) bool {
	return applyIdentityWithConfig(payload, s.config())
}

func applyIdentityWithConfig(payload map[string]any, cfg *collectorConfig) bool {
	if !cfg.identityEnabled() {
		return false
	}
	if !cfg.authIdentityWins || cfg.allowPayloadIdentity {
		return false
	}

	modified := false
	if cfg.boundServiceName != "" {
		payload["service"] = cfg.boundServiceName
		serviceObj := objectAt(payload, "service_identity")
		serviceObj["name"] = cfg.boundServiceName
		modified = true
		if cfg.boundServiceVersion != "" {
			serviceObj["version"] = cfg.boundServiceVersion
		}
	}
	if cfg.boundEnvironment != "" || cfg.boundRegion != "" {
		deployment := objectAt(payload, "deployment")
		if cfg.boundEnvironment != "" {
			deployment["environment"] = cfg.boundEnvironment
		}
		if cfg.boundRegion != "" {
			deployment["region"] = cfg.boundRegion
		}
		modified = true
	}
	if cfg.boundTenantID != "" {
		objectAt(payload, "tenant")["id"] = cfg.boundTenantID
		modified = true
	}
	if cfg.boundWorkspaceID != "" {
		payload["workspace"] = map[string]any{"id": cfg.boundWorkspaceID}
		modified = true
	}
	if cfg.boundOrganizationID != "" {
		payload["organization"] = map[string]any{"id": cfg.boundOrganizationID}
		modified = true
	}
	return modified
}

func (s *collectorState) applyCollectorRedaction(payload map[string]any) bool {
	return applyCollectorRedactionWithConfig(payload, s.config())
}

func applyCollectorRedactionWithConfig(payload map[string]any, cfg *collectorConfig) bool {
	if !cfg.redactionEnabled() {
		return false
	}
	mode := strings.ToLower(strings.TrimSpace(cfg.privacyMode))
	if mode == "off" || (!cfg.collectorRedaction && !cfg.emergencyRedaction) {
		return false
	}
	blocked := make(map[string]struct{}, len(cfg.privacyBlocklist))
	for _, key := range cfg.privacyBlocklist {
		blocked[normalizeSensitiveKey(key)] = struct{}{}
	}
	if len(blocked) == 0 && !cfg.secretScan {
		return false
	}
	return redactObject(payload, blocked, cfg.secretScan)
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

func countFields(value any) int {
	switch typed := value.(type) {
	case map[string]any:
		total := len(typed)
		for _, child := range typed {
			total += countFields(child)
		}
		return total
	case []any:
		total := 0
		for _, child := range typed {
			total += countFields(child)
		}
		return total
	default:
		return 0
	}
}

func maxDepth(value any) int {
	switch typed := value.(type) {
	case map[string]any:
		maxChild := 0
		for _, child := range typed {
			if depth := maxDepth(child); depth > maxChild {
				maxChild = depth
			}
		}
		return 1 + maxChild
	case []any:
		maxChild := 0
		for _, child := range typed {
			if depth := maxDepth(child); depth > maxChild {
				maxChild = depth
			}
		}
		return 1 + maxChild
	default:
		return 1
	}
}

func firstStringLongerThan(value any, limit int, path string) (string, int, bool) {
	switch typed := value.(type) {
	case map[string]any:
		for key, child := range typed {
			childPath := key
			if path != "" {
				childPath = path + "." + key
			}
			if foundPath, length, ok := firstStringLongerThan(child, limit, childPath); ok {
				return foundPath, length, true
			}
		}
	case []any:
		for i, child := range typed {
			childPath := fmt.Sprintf("%s[%d]", path, i)
			if foundPath, length, ok := firstStringLongerThan(child, limit, childPath); ok {
				return foundPath, length, true
			}
		}
	case string:
		if len(typed) > limit {
			if path == "" {
				path = "<root>"
			}
			return path, len(typed), true
		}
	}
	return "", 0, false
}
