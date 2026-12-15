package main

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	processing "github.com/astraive/loza/collector/internal/processing"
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

// prepareParsedEvent runs collector-side payload limit checks, canonical alias
// normalization, identity binding, collector redaction, and authorized
// ownership stamping directly on a shared ParsedEvent without re-unmarshaling
// or re-marshaling.
func (s *collectorState) prepareParsedEvent(ctx context.Context, ev *processing.ParsedEvent, aliasesNormalized bool) *governanceError {
	cfg := s.config()
	return s.prepareParsedEventWithConfig(ctx, ev, cfg, cfg.limitsEnabled(), aliasesNormalized)
}

func (s *collectorState) prepareParsedEventWithConfig(ctx context.Context, ev *processing.ParsedEvent, cfg *collectorConfig, limitsOn bool, aliasesNormalized bool) *governanceError {
	if limitsOn && cfg.maxEventBytes > 0 && int64(len(ev.Raw)) > cfg.maxEventBytes {
		return &governanceError{
			Code:    "event_too_large",
			Message: fmt.Sprintf("event exceeds max_event_bytes (%d > %d)", len(ev.Raw), cfg.maxEventBytes),
		}
	}

	if err := enforcePayloadLimitsWithConfig(ev.Data, cfg, limitsOn); err != nil {
		return err
	}

	if !aliasesNormalized && normalizeCanonicalAliases(ev.Data) {
		ev.Dirty = true
	}
	if applyIdentityWithConfig(ev.Data, cfg) {
		ev.Dirty = true
	}
	if applyCollectorRedactionWithConfig(ev.Data, cfg) {
		ev.Dirty = true
	}
	if ctx != nil {
		if scope, ok := publichttp.AuthorizedCollectorFromContext(ctx); ok && strings.TrimSpace(scope.Name) != "" {
			stamped, gerr := stampAuthorizedOwnership(ev.Data, scope)
			if gerr != nil {
				return gerr
			}
			if stamped {
				ev.Dirty = true
			}
		}
	}
	return nil
}

func normalizeCanonicalAliases(payload map[string]any) bool {
	if _, hasAlias := payload["event_type"]; !hasAlias {
		return false
	}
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
	if cfg.maxAttrCount <= 0 && cfg.maxAttrDepth <= 0 && cfg.maxStringLength <= 0 {
		return nil
	}
	stats := inspectPayloadLimits(payload, cfg.maxStringLength)
	if cfg.maxAttrCount > 0 && stats.fields > cfg.maxAttrCount {
		return &governanceError{
			Code:    "attr_count_exceeded",
			Message: fmt.Sprintf("event field count exceeds max_attr_count (%d > %d)", stats.fields, cfg.maxAttrCount),
		}
	}
	if cfg.maxAttrDepth > 0 && stats.depth > cfg.maxAttrDepth {
		return &governanceError{
			Code:    "attr_depth_exceeded",
			Message: fmt.Sprintf("event depth exceeds max_attr_depth (%d > %d)", stats.depth, cfg.maxAttrDepth),
		}
	}
	if cfg.maxStringLength > 0 && stats.hasLongString {
		path := stats.longStringPath
		if path == "" {
			path = "<root>"
		}
		return &governanceError{
			Code:    "string_too_long",
			Message: fmt.Sprintf("field %s exceeds max_string_length (%d > %d)", path, stats.longStringLen, cfg.maxStringLength),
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

func buildPrivacyBlocklistSet(blocklist []string) map[string]struct{} {
	if len(blocklist) == 0 {
		return nil
	}
	blocked := make(map[string]struct{}, len(blocklist))
	for _, key := range blocklist {
		blocked[normalizeSensitiveKey(key)] = struct{}{}
	}
	return blocked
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
	blocked := cfg.privacyBlocklistSet
	if blocked == nil && len(cfg.privacyBlocklist) > 0 {
		blocked = buildPrivacyBlocklistSet(cfg.privacyBlocklist)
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

type payloadLimitStats struct {
	fields         int
	depth          int
	longStringPath string
	longStringLen  int
	hasLongString  bool
}

// inspectPayloadLimits computes field count, maximum nesting depth, and the
// first string exceeding maxStringLength in a single recursive walk. Field path
// strings are constructed only while unwinding from an offending string, so
// valid payloads perform zero path allocations.
func inspectPayloadLimits(value any, maxStringLength int) payloadLimitStats {
	switch typed := value.(type) {
	case map[string]any:
		stats := payloadLimitStats{fields: len(typed)}
		maxChildDepth := 0
		for key, child := range typed {
			childStats := inspectPayloadLimits(child, maxStringLength)
			stats.fields += childStats.fields
			if childStats.depth > maxChildDepth {
				maxChildDepth = childStats.depth
			}
			if !stats.hasLongString && childStats.hasLongString {
				stats.hasLongString = true
				stats.longStringLen = childStats.longStringLen
				switch {
				case childStats.longStringPath == "":
					stats.longStringPath = key
				case childStats.longStringPath[0] == '[':
					stats.longStringPath = key + childStats.longStringPath
				default:
					stats.longStringPath = key + "." + childStats.longStringPath
				}
			}
		}
		stats.depth = 1 + maxChildDepth
		return stats
	case []any:
		var stats payloadLimitStats
		maxChildDepth := 0
		for i, child := range typed {
			childStats := inspectPayloadLimits(child, maxStringLength)
			stats.fields += childStats.fields
			if childStats.depth > maxChildDepth {
				maxChildDepth = childStats.depth
			}
			if !stats.hasLongString && childStats.hasLongString {
				stats.hasLongString = true
				stats.longStringLen = childStats.longStringLen
				switch {
				case childStats.longStringPath == "":
					stats.longStringPath = fmt.Sprintf("[%d]", i)
				case childStats.longStringPath[0] == '[':
					stats.longStringPath = fmt.Sprintf("[%d]%s", i, childStats.longStringPath)
				default:
					stats.longStringPath = fmt.Sprintf("[%d].%s", i, childStats.longStringPath)
				}
			}
		}
		stats.depth = 1 + maxChildDepth
		return stats
	case string:
		stats := payloadLimitStats{depth: 1}
		if maxStringLength > 0 && len(typed) > maxStringLength {
			stats.hasLongString = true
			stats.longStringLen = len(typed)
		}
		return stats
	default:
		return payloadLimitStats{depth: 1}
	}
}
