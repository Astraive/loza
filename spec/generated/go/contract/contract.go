package contract

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
)

const (
	LOZASpecVersion           = "v1"
	LOZAEventVersion          = "v1"
	LOZAIngestAPIVersion      = "v1"
	MaxEventBytes             = 65536
	MaxBatchEvents            = 1000
	MaxBatchBytes             = 1048576
	MaxCollectorResponseBytes = 10485760
	MaxAttrsDepth             = 8
	MaxAttrKeyLength          = 128
	MaxAttrValueLength        = 4096
	MaxErrorStackLength       = 16384
	CollectorScopePrefix      = "/collectors/{collector}"

	DefaultContentType     = "application/json"
	DefaultEncoding        = "gzip"
	DefaultCompression     = true
	DefaultNDJSON          = false
	DefaultBatchSize       = 100
	DefaultFlushIntervalMS = 5000
	DefaultMaxRetries      = 3
	DefaultTotalAttempts   = 4
	DefaultBaseDelayMS     = 100
	DefaultMaxDelayMS      = 30000
	DefaultTimeoutMS       = 5000
)

type CollectorRouteScope string

const (
	CollectorRouteScopeData   CollectorRouteScope = "dataRoute"
	CollectorRouteScopeGlobal CollectorRouteScope = "globalRoute"
	CollectorRouteScopePublic CollectorRouteScope = "public"
)

type CollectorRoute struct {
	Method string
	Path   string
	Scope  CollectorRouteScope
}

var (
	RouteIngest                 = CollectorRoute{Method: "POST", Path: "/events", Scope: CollectorRouteScopeData}
	RouteIngestLegacy           = CollectorRoute{Method: "POST", Path: "/ingest", Scope: CollectorRouteScopeData}
	RouteIngestBatch            = CollectorRoute{Method: "POST", Path: "/events/batch", Scope: CollectorRouteScopeData}
	RouteIngestNDJSON           = CollectorRoute{Method: "POST", Path: "/events/ndjson", Scope: CollectorRouteScopeData}
	RouteValidate               = CollectorRoute{Method: "POST", Path: "/validate", Scope: CollectorRouteScopeData}
	RouteOTLPLogs               = CollectorRoute{Method: "POST", Path: "/otlp/logs", Scope: CollectorRouteScopeData}
	RouteV1Logs                 = CollectorRoute{Method: "POST", Path: "/v1/logs", Scope: CollectorRouteScopeData}
	RouteV1Traces               = CollectorRoute{Method: "POST", Path: "/v1/traces", Scope: CollectorRouteScopeData}
	RouteV1Metrics              = CollectorRoute{Method: "POST", Path: "/v1/metrics", Scope: CollectorRouteScopeData}
	RouteHealth                 = CollectorRoute{Method: "GET", Path: "/health", Scope: CollectorRouteScopePublic}
	RouteHealthz                = CollectorRoute{Method: "GET", Path: "/healthz", Scope: CollectorRouteScopePublic}
	RouteReady                  = CollectorRoute{Method: "GET", Path: "/ready", Scope: CollectorRouteScopePublic}
	RouteReadyz                 = CollectorRoute{Method: "GET", Path: "/readyz", Scope: CollectorRouteScopePublic}
	RouteVersion                = CollectorRoute{Method: "GET", Path: "/version", Scope: CollectorRouteScopePublic}
	RouteStatus                 = CollectorRoute{Method: "GET", Path: "/status", Scope: CollectorRouteScopeData}
	RouteSinksList              = CollectorRoute{Method: "GET", Path: "/sinks", Scope: CollectorRouteScopeData}
	RouteSinkGet                = CollectorRoute{Method: "GET", Path: "/sinks/{name}", Scope: CollectorRouteScopeData}
	RouteSinksTest              = CollectorRoute{Method: "POST", Path: "/sinks/{name}/test", Scope: CollectorRouteScopeGlobal}
	RouteSchemaList             = CollectorRoute{Method: "GET", Path: "/schema", Scope: CollectorRouteScopeData}
	RouteSchemaFields           = CollectorRoute{Method: "GET", Path: "/schema/fields", Scope: CollectorRouteScopeData}
	RouteSchemaCheck            = CollectorRoute{Method: "POST", Path: "/schema/check", Scope: CollectorRouteScopeData}
	RouteSchemaDiff             = CollectorRoute{Method: "POST", Path: "/schema/diff", Scope: CollectorRouteScopeData}
	RouteSchemaPublish          = CollectorRoute{Method: "POST", Path: "/schema/publish", Scope: CollectorRouteScopeGlobal}
	RouteSchemaBlueprintList    = CollectorRoute{Method: "GET", Path: "/schema/blueprint", Scope: CollectorRouteScopeData}
	RouteSchemaBlueprintPublish = CollectorRoute{Method: "POST", Path: "/schema/blueprint", Scope: CollectorRouteScopeGlobal}
	RouteQuery                  = CollectorRoute{Method: "POST", Path: "/query", Scope: CollectorRouteScopeData}
	RouteQueryLQL               = CollectorRoute{Method: "POST", Path: "/lql/query", Scope: CollectorRouteScopeData}
	RouteDatabaseConnections    = CollectorRoute{Method: "GET", Path: "/database/connections", Scope: CollectorRouteScopeData}
	RouteDatabaseConnectionTest = CollectorRoute{Method: "POST", Path: "/database/connections/{name}/test", Scope: CollectorRouteScopeData}
	RouteDatabaseQuery          = CollectorRoute{Method: "POST", Path: "/database/query", Scope: CollectorRouteScopeData}
	RouteErrorGroupsTriageList  = CollectorRoute{Method: "GET", Path: "/error-groups/triage", Scope: CollectorRouteScopeData}
	RouteErrorGroupTriageUpsert = CollectorRoute{Method: "PUT", Path: "/error-groups/{fingerprint}/triage", Scope: CollectorRouteScopeData}
	RouteTail                   = CollectorRoute{Method: "GET", Path: "/tail", Scope: CollectorRouteScopeData}
	RouteReplay                 = CollectorRoute{Method: "POST", Path: "/replay", Scope: CollectorRouteScopeGlobal}
	RouteAuditPII               = CollectorRoute{Method: "POST", Path: "/audit/pii", Scope: CollectorRouteScopeGlobal}
	RoutePolicyValidate         = CollectorRoute{Method: "POST", Path: "/policy/validate", Scope: CollectorRouteScopeData}
	RouteRetentionApply         = CollectorRoute{Method: "POST", Path: "/retention/apply", Scope: CollectorRouteScopeGlobal}
	RouteKeysCreate             = CollectorRoute{Method: "POST", Path: "/keys", Scope: CollectorRouteScopeData}
	RouteKeysRevoke             = CollectorRoute{Method: "DELETE", Path: "/keys/{id}", Scope: CollectorRouteScopeData}
	RouteKeysRevokePost         = CollectorRoute{Method: "POST", Path: "/keys/{id}/revoke", Scope: CollectorRouteScopeData}
	RouteKeysRotate             = CollectorRoute{Method: "POST", Path: "/keys/{id}/rotate", Scope: CollectorRouteScopeData}
	RouteDeleteEvent            = CollectorRoute{Method: "DELETE", Path: "/events/{event_id}", Scope: CollectorRouteScopeData}
	RouteDeleteByTenant         = CollectorRoute{Method: "DELETE", Path: "/events/by-tenant/{tenant_id}", Scope: CollectorRouteScopeData}
	RouteDeleteByUser           = CollectorRoute{Method: "DELETE", Path: "/events/by-user/{user_id}", Scope: CollectorRouteScopeData}
	RouteDLQList                = CollectorRoute{Method: "GET", Path: "/dlq", Scope: CollectorRouteScopeGlobal}
	RouteDLQReplayAll           = CollectorRoute{Method: "POST", Path: "/dlq/replay", Scope: CollectorRouteScopeGlobal}
	RouteDLQRead                = CollectorRoute{Method: "GET", Path: "/dlq/{id}", Scope: CollectorRouteScopeGlobal}
	RouteDLQReplay              = CollectorRoute{Method: "POST", Path: "/dlq/{id}/replay", Scope: CollectorRouteScopeGlobal}
	RouteDLQDelete              = CollectorRoute{Method: "DELETE", Path: "/dlq/{id}", Scope: CollectorRouteScopeGlobal}
	RouteWSTicket               = CollectorRoute{Method: "POST", Path: "/ws/ticket", Scope: CollectorRouteScopeData}
	RouteWSTail                 = CollectorRoute{Method: "GET", Path: "/ws/tail", Scope: CollectorRouteScopeData}
)

var CollectorRoutes = map[string]CollectorRoute{
	"ingest":                    RouteIngest,
	"ingest_legacy":             RouteIngestLegacy,
	"ingest_batch":              RouteIngestBatch,
	"ingest_ndjson":             RouteIngestNDJSON,
	"validate":                  RouteValidate,
	"otlp_logs":                 RouteOTLPLogs,
	"v1_logs":                   RouteV1Logs,
	"v1_traces":                 RouteV1Traces,
	"v1_metrics":                RouteV1Metrics,
	"health":                    RouteHealth,
	"healthz":                   RouteHealthz,
	"ready":                     RouteReady,
	"readyz":                    RouteReadyz,
	"version":                   RouteVersion,
	"status":                    RouteStatus,
	"sinks_list":                RouteSinksList,
	"sink_get":                  RouteSinkGet,
	"sinks_test":                RouteSinksTest,
	"schema_list":               RouteSchemaList,
	"schema_fields":             RouteSchemaFields,
	"schema_check":              RouteSchemaCheck,
	"schema_diff":               RouteSchemaDiff,
	"schema_publish":            RouteSchemaPublish,
	"schema_blueprint_list":     RouteSchemaBlueprintList,
	"schema_blueprint_publish":  RouteSchemaBlueprintPublish,
	"query":                     RouteQuery,
	"query_lql":                 RouteQueryLQL,
	"database_connections":      RouteDatabaseConnections,
	"database_connection_test":  RouteDatabaseConnectionTest,
	"database_query":            RouteDatabaseQuery,
	"error_groups_triage_list":  RouteErrorGroupsTriageList,
	"error_group_triage_upsert": RouteErrorGroupTriageUpsert,
	"tail":                      RouteTail,
	"replay":                    RouteReplay,
	"audit_pii":                 RouteAuditPII,
	"policy_validate":           RoutePolicyValidate,
	"retention_apply":           RouteRetentionApply,
	"keys_create":               RouteKeysCreate,
	"keys_revoke":               RouteKeysRevoke,
	"keys_revoke_post":          RouteKeysRevokePost,
	"keys_rotate":               RouteKeysRotate,
	"delete_event":              RouteDeleteEvent,
	"delete_by_tenant":          RouteDeleteByTenant,
	"delete_by_user":            RouteDeleteByUser,
	"dlq_list":                  RouteDLQList,
	"dlq_replay_all":            RouteDLQReplayAll,
	"dlq_read":                  RouteDLQRead,
	"dlq_replay":                RouteDLQReplay,
	"dlq_delete":                RouteDLQDelete,
	"ws_ticket":                 RouteWSTicket,
	"ws_tail":                   RouteWSTail,
}

var rfc3339Pattern = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2}))$`)

type SourceInfo struct {
	SDK     string `json:"sdk"`
	Version string `json:"version"`
	Service string `json:"service"`
}

type IngestEnvelope struct {
	APIVersion string            `json:"api_version"`
	Source     SourceInfo        `json:"source"`
	Events     []json.RawMessage `json:"events"`
}

type EventAck struct {
	Index     *int   `json:"index,omitempty"`
	EventID   string `json:"event_id,omitempty"`
	Status    string `json:"status,omitempty"`
	Retryable bool   `json:"retryable,omitempty"`
	Reason    string `json:"reason,omitempty"`
	Code      string `json:"code,omitempty"`
	Message   string `json:"message,omitempty"`
	Duplicate bool   `json:"duplicate,omitempty"`
}

type EventError struct {
	Index     *int   `json:"index,omitempty"`
	Code      string `json:"code,omitempty"`
	Message   string `json:"message,omitempty"`
	Retryable bool   `json:"retryable,omitempty"`
	Field     string `json:"field,omitempty"`
	EventID   string `json:"event_id,omitempty"`
}

type CollectorResponse struct {
	RequestID    string       `json:"request_id,omitempty"`
	Status       string       `json:"status,omitempty"`
	Accepted     int          `json:"accepted,omitempty"`
	Rejected     int          `json:"rejected,omitempty"`
	Invalid      int          `json:"invalid,omitempty"`
	Quarantined  int          `json:"quarantined,omitempty"`
	Duplicates   int          `json:"duplicates,omitempty"`
	Deduped      int          `json:"deduped,omitempty"`
	RetryAfterMS *int         `json:"retry_after_ms,omitempty"`
	Reason       string       `json:"reason,omitempty"`
	Error        string       `json:"error,omitempty"`
	Acks         []EventAck   `json:"acks,omitempty"`
	Errors       []EventError `json:"errors,omitempty"`
}

type ValidationError struct {
	Field     string `json:"field"`
	Code      string `json:"code"`
	Message   string `json:"message"`
	EventID   string `json:"event_id,omitempty"`
	Retryable bool   `json:"retryable,omitempty"`
}

type ValidationErrors []ValidationError

func (errs ValidationErrors) Error() string {
	if len(errs) == 0 {
		return ""
	}
	return errs[0].Message
}

func set(values ...string) map[string]struct{} {
	out := make(map[string]struct{}, len(values))
	for _, value := range values {
		out[value] = struct{}{}
	}
	return out
}

var AllowedKinds = set("event", "http", "job", "queue", "cli", "cron", "log", "checkpoint", "agent", "ai")
var AllowedLevels = set("debug", "info", "notice", "warn", "error", "fatal")
var AllowedOutcomes = set("success", "error", "partial", "abandoned", "retried", "cancelled", "timeout", "skipped", "rejected", "quarantined", "unknown")
var AllowedPartialReasons = set("not_finished", "process_exit", "timeout", "panic", "collector_unavailable")
var AllowedEventStates = set("created", "active", "finished", "emitting", "emitted", "invalid", "dropped", "emit_failed", "spooled", "dlq_written", "failed_validation", "delivery_failed")
var AllowedSourceSDKs = set("loza-cli", "loza-go", "loza-js", "loza-py", "loza-rs")
var AllowedTopLevelFields = set("attrs", "checkpoints", "collector", "delivery_attempts", "deployment", "duration_ms", "environment", "error", "errors", "event", "event_id", "event_state", "event_version", "finished_at", "groups", "http", "incident_id", "kind", "level", "links", "message", "method", "organization", "outcome", "parent_span_id", "partial", "partial_reason", "path", "pii", "processes", "redaction", "release", "request_id", "resource", "route", "sampling", "schema_version", "sdk", "service", "source", "span_id", "started_at", "status_code", "tenant", "timers", "timestamp", "trace_flags", "trace_id", "user", "version", "workspace")
var AllowedCollectorStatuses = set("accepted", "partial", "rejected", "invalid", "quarantined")
var CanonicalFieldSet = AllowedTopLevelFields

func IsCanonical(key string) bool {
	_, ok := CanonicalFieldSet[key]
	return ok
}

func LooksLikeLozaEventMap(payload map[string]any) bool {
	if payload == nil {
		return false
	}
	_, hasSchema := payload["schema_version"]
	_, hasVersion := payload["event_version"]
	_, hasEvent := payload["event"]
	_, hasAlias := payload["event_type"]
	return hasSchema || hasVersion || hasEvent || hasAlias
}

func NormalizeEventAliasesCopyMap(payload map[string]any) (map[string]any, bool) {
	copyPayload := make(map[string]any, len(payload))
	for key, value := range payload {
		copyPayload[key] = value
	}
	if event, ok := copyPayload["event"].(string); ok && strings.TrimSpace(event) != "" {
		if _, hasAlias := copyPayload["event_type"]; hasAlias {
			delete(copyPayload, "event_type")
			return copyPayload, true
		}
		return copyPayload, false
	}
	if alias, ok := copyPayload["event_type"].(string); ok && strings.TrimSpace(alias) != "" {
		copyPayload["event"] = strings.TrimSpace(alias)
		delete(copyPayload, "event_type")
		return copyPayload, true
	}
	return copyPayload, false
}

func NormalizeEventAliasesMap(payload map[string]any) bool {
	normalized, changed := NormalizeEventAliasesCopyMap(payload)
	for key := range payload {
		delete(payload, key)
	}
	for key, value := range normalized {
		payload[key] = value
	}
	return changed
}

func BuildIngestEnvelope(sdk, version, service string, events []json.RawMessage) IngestEnvelope {
	if strings.TrimSpace(service) == "" {
		service = "unknown"
	}
	return IngestEnvelope{APIVersion: LOZAIngestAPIVersion, Source: SourceInfo{SDK: sdk, Version: version, Service: service}, Events: events}
}

func MarshalIngestEnvelope(sdk, version, service string, events []json.RawMessage) ([]byte, error) {
	return json.Marshal(BuildIngestEnvelope(sdk, version, service, events))
}

func ParseCollectorResponse(raw []byte) (CollectorResponse, error) {
	var payload CollectorResponse
	err := json.Unmarshal(bytes.TrimSpace(raw), &payload)
	return payload, err
}

func ClampRetryDelayMS(delayMS, maxDelayMS int) int {
	if maxDelayMS <= 0 || delayMS <= 0 {
		return 0
	}
	if delayMS > maxDelayMS {
		return maxDelayMS
	}
	return delayMS
}

func (r CollectorResponse) RetryableError() (bool, string) {
	for _, item := range r.Errors {
		if item.Retryable {
			return true, firstNonEmpty(item.Message, item.Code, "retryable_error")
		}
	}
	for _, ack := range r.Acks {
		if ack.Retryable {
			return true, firstNonEmpty(ack.Message, ack.Reason, ack.Status, "retryable_ack")
		}
	}
	return false, ""
}

func (r CollectorResponse) matchedQuarantinedErrors() []bool {
	matched := make([]bool, len(r.Errors))
	if r.Quarantined <= 0 || r.Rejected > 0 || r.Invalid > 0 || r.Status == "rejected" || r.Status == "invalid" {
		return matched
	}
	eventIndexes := make(map[string]map[int]struct{})
	addEventIndex := func(eventID string, index *int) {
		if eventID == "" || index == nil {
			return
		}
		if eventIndexes[eventID] == nil {
			eventIndexes[eventID] = make(map[int]struct{})
		}
		eventIndexes[eventID][*index] = struct{}{}
	}
	for _, ack := range r.Acks {
		addEventIndex(ack.EventID, ack.Index)
	}
	for _, item := range r.Errors {
		addEventIndex(item.EventID, item.Index)
	}
	quarantineKeys := make([]string, len(r.Acks))
	quarantineKeyIDs := make(map[string]string)
	conflictingKeys := make(map[string]bool)
	ambiguous := false
	for i, ack := range r.Acks {
		if ack.Status != "quarantined" || ack.Retryable {
			continue
		}
		key := ""
		switch {
		case ack.Index != nil:
			key = fmt.Sprintf("index:%d", *ack.Index)
		case ack.EventID != "":
			switch indexes := eventIndexes[ack.EventID]; len(indexes) {
			case 0:
				key = "event:" + ack.EventID
			case 1:
				for idx := range indexes {
					key = fmt.Sprintf("index:%d", idx)
				}
			default:
				ambiguous = true
				key = fmt.Sprintf("ambiguous-event:%d", i)
			}
		default:
			key = fmt.Sprintf("position:%d", i)
		}
		quarantineKeys[i] = key
		if prevID := quarantineKeyIDs[key]; prevID != "" && ack.EventID != "" && prevID != ack.EventID {
			conflictingKeys[key] = true
		} else if ack.EventID != "" {
			quarantineKeyIDs[key] = ack.EventID
		}
	}
	distinct := make(map[string]struct{})
	for _, key := range quarantineKeys {
		if key != "" {
			distinct[key] = struct{}{}
		}
	}
	if !ambiguous && len(distinct) == r.Quarantined {
		for i, ack := range r.Acks {
			key := quarantineKeys[i]
			if key == "" || conflictingKeys[key] {
				continue
			}
			for j, item := range r.Errors {
				if item.Retryable {
					continue
				}
				identifiersAgree := item.EventID == "" || ack.EventID == "" || item.EventID == ack.EventID
				sameIndex := item.Index != nil && ack.Index != nil && *item.Index == *ack.Index
				sameEventID := item.EventID != "" && item.EventID == ack.EventID &&
					len(eventIndexes[item.EventID]) <= 1 &&
					(item.Index == nil || ack.Index == nil || *item.Index == *ack.Index)
				if identifiersAgree && (sameIndex || sameEventID) {
					matched[j] = true
				}
			}
		}
	}
	return matched
}

func (r CollectorResponse) SummaryMessage() string {
	return firstNonEmpty(r.Error, r.Reason, fmt.Sprintf("accepted=%d rejected=%d invalid=%d", r.Accepted, r.Rejected, r.Invalid))
}

func (r CollectorResponse) PermanentFailure() (bool, string) {
	matched := r.matchedQuarantinedErrors()
	for i, item := range r.Errors {
		if item.Retryable || matched[i] {
			continue
		}
		return true, firstNonEmpty(item.Message, item.Code, "permanent collector error")
	}
	for _, ack := range r.Acks {
		if !ack.Retryable && (ack.Status == "rejected" || ack.Status == "invalid") {
			return true, firstNonEmpty(ack.Message, ack.Reason, ack.Status)
		}
	}
	if r.Status == "rejected" || r.Status == "invalid" || r.Rejected > 0 || r.Invalid > 0 {
		return true, r.SummaryMessage()
	}
	if r.Status == "partial" || r.Status == "quarantined" {
		if r.Quarantined > 0 && r.Rejected == 0 && r.Invalid == 0 {
			return false, ""
		}
		return true, r.SummaryMessage()
	}
	return false, ""
}

func ClassifyCollectorResponse(statusCode int, r CollectorResponse) (string, string) {
	if retryable, msg := r.RetryableError(); retryable {
		return "retryable", firstNonEmpty(msg, r.SummaryMessage())
	}
	if statusCode == 429 || statusCode == 503 {
		return "retryable", r.SummaryMessage()
	}
	failed, permMsg := r.PermanentFailure()
	if statusCode >= 300 {
		return "permanent", firstNonEmpty(permMsg, r.SummaryMessage())
	}
	if failed {
		return "permanent", firstNonEmpty(permMsg, r.SummaryMessage())
	}
	return "success", ""
}

func ValidateFlexibleJSONBytes(raw []byte, strict bool) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return ValidationErrors{{Field: "payload", Code: "empty_payload", Message: "payload is empty"}}
	}
	if len(trimmed) > MaxBatchBytes {
		return ValidationErrors{{Field: "payload", Code: "too_large", Message: fmt.Sprintf("payload exceeds max_batch_size_bytes (%d > %d)", len(trimmed), MaxBatchBytes)}}
	}
	if json.Valid(trimmed) {
		var payload any
		if err := json.Unmarshal(trimmed, &payload); err != nil {
			return err
		}
		return validateAny(payload, strict)
	}
	// NDJSON path: bound each raw line before unmarshalling it.
	for _, line := range bytes.Split(trimmed, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		if len(line) > MaxEventBytes {
			return ValidationErrors{{Field: "payload", Code: "too_large", Message: fmt.Sprintf("event exceeds max_event_size_bytes (%d > %d)", len(line), MaxEventBytes)}}
		}
	}
	scanner := bufio.NewScanner(bytes.NewReader(trimmed))
	// bufio.Scanner defaults to a 64 KiB token limit. A single NDJSON record
	// (for example inside an "events" wrapper) can be larger than that, and
	// the Python emitter's splitlines() path has no such limit. Size the buffer
	// to the whole payload so no line is silently skipped, then surface any
	// scanner error (such as bufio.ErrTooLong) instead of returning nil.
	scanner.Buffer(make([]byte, 0, 64*1024), len(trimmed))
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var payload any
		if err := json.Unmarshal(line, &payload); err != nil {
			return err
		}
		if err := validateAny(payload, strict); err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		return ValidationErrors{{Field: "payload", Code: "invalid_ndjson", Message: fmt.Sprintf("failed to read NDJSON payload: %v", err)}}
	}
	return nil
}

func ValidateEventBytes(raw []byte, strict bool) error {
	var payload map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(raw), &payload); err != nil {
		return err
	}
	return ValidateEventMap(payload, strict)
}

func ValidateCollectorResponseMap(payload map[string]any) error {
	errs := ValidationErrors{}
	requireString(payload, "request_id", "missing_request_id", &errs)
	requireString(payload, "status", "missing_status", &errs)

	// Validate status is one of the allowed values
	if status, ok := payload["status"].(string); ok {
		if _, exists := AllowedCollectorStatuses[strings.TrimSpace(status)]; !exists {
			errs = append(errs, ValidationError{Field: "status", Code: "invalid_status", Message: fmt.Sprintf("field \"status\" must be one of: accepted, partial, rejected, invalid, quarantined; got %q", status)})
		}
	}

	optionalInteger(payload, "accepted", &errs)
	optionalInteger(payload, "rejected", &errs)
	optionalInteger(payload, "invalid", &errs)
	optionalInteger(payload, "deduped", &errs)
	if len(errs) == 0 {
		return nil
	}
	return errs
}

func ValidateEventMap(payload map[string]any, strict bool) error {
	errs := ValidateEventMapDetailed(payload, strict)
	if len(errs) == 0 {
		return nil
	}
	return errs
}

func ValidateEventMapDetailed(payload map[string]any, strict bool) ValidationErrors {
	errs := ValidationErrors{}

	// Enforce the per-event byte limit after parsing, independent of payload shape.
	encoded, marshalErr := json.Marshal(payload)
	if marshalErr == nil && len(encoded) > MaxEventBytes {
		errs = append(errs, ValidationError{Field: "payload", Code: "too_large", Message: fmt.Sprintf("event exceeds max_event_size_bytes (%d > %d)", len(encoded), MaxEventBytes)})
	}

	// STRICT MODE: Reject aliases BEFORE normalization
	if strict {
		if _, hasAlias := payload["event_type"]; hasAlias {
			errs = append(errs, ValidationError{Field: "event_type", Code: "alias_not_allowed", Message: "field \"event_type\" is not allowed in strict mode; use \"event\" instead"})
		}
	}

	normalized, _ := NormalizeEventAliasesCopyMap(payload)

	if strict {
		for key := range normalized {
			if _, ok := AllowedTopLevelFields[key]; !ok {
				errs = append(errs, ValidationError{Field: key, Code: "unknown_strict_field", Message: fmt.Sprintf("field %q is not allowed by strict schema", key)})
			}
		}
	}
	requireEnum(normalized, "schema_version", set(LOZASpecVersion), "unsupported_schema_version", &errs)
	requireEnum(normalized, "event_version", set(LOZAEventVersion), "unsupported_event_version", &errs)
	requireString(normalized, "event_id", "missing_event_id", &errs)
	requireTimestamp(normalized, "timestamp", &errs)
	requireService(normalized, &errs)
	requireString(normalized, "event", "missing_event", &errs)
	requireEnum(normalized, "kind", AllowedKinds, "invalid_enum", &errs)
	optionalEnum(normalized, "level", AllowedLevels, &errs)
	optionalEnum(normalized, "outcome", AllowedOutcomes, &errs)
	optionalEnum(normalized, "partial_reason", AllowedPartialReasons, &errs)
	optionalEnum(normalized, "event_state", AllowedEventStates, &errs)
	optionalInteger(normalized, "duration_ms", &errs)
	optionalStatusCode(normalized, "status_code", &errs)
	return errs
}

func requireString(payload map[string]any, field, code string, errs *ValidationErrors) {
	value, ok := payload[field].(string)
	if !ok || strings.TrimSpace(value) == "" {
		*errs = append(*errs, ValidationError{Field: field, Code: code, Message: fmt.Sprintf("field %q must be a non-empty string", field)})
	}
}

func requireEnum(payload map[string]any, field string, allowed map[string]struct{}, code string, errs *ValidationErrors) {
	requireString(payload, field, code, errs)
	if value, ok := payload[field].(string); ok && strings.TrimSpace(value) != "" {
		if _, exists := allowed[strings.TrimSpace(value)]; !exists {
			*errs = append(*errs, ValidationError{Field: field, Code: code, Message: fmt.Sprintf("field %q has unsupported value %q", field, value)})
		}
	}
}

func optionalEnum(payload map[string]any, field string, allowed map[string]struct{}, errs *ValidationErrors) {
	value, ok := payload[field]
	if !ok {
		return
	}
	text, ok := value.(string)
	if !ok || strings.TrimSpace(text) == "" {
		*errs = append(*errs, ValidationError{Field: field, Code: "invalid_type", Message: fmt.Sprintf("field %q must be a non-empty string when set", field)})
		return
	}
	if _, exists := allowed[strings.TrimSpace(text)]; !exists {
		*errs = append(*errs, ValidationError{Field: field, Code: "invalid_enum", Message: fmt.Sprintf("field %q has unsupported value %q", field, text)})
	}
}

func optionalInteger(payload map[string]any, field string, errs *ValidationErrors) {
	value, ok := payload[field]
	if !ok {
		return
	}
	switch typed := value.(type) {
	case float64:
		if typed >= 0 && typed == float64(int64(typed)) {
			return
		}
	case int, int32, int64, uint, uint32, uint64:
		return
	}
	*errs = append(*errs, ValidationError{Field: field, Code: "invalid_integer", Message: fmt.Sprintf("field %q must be a non-negative integer", field)})
}

func optionalStatusCode(payload map[string]any, field string, errs *ValidationErrors) {
	value, ok := payload[field]
	if !ok {
		return
	}
	var code int
	switch typed := value.(type) {
	case float64:
		code = int(typed)
	case int:
		code = typed
	case int32:
		code = int(typed)
	case int64:
		code = int(typed)
	default:
		*errs = append(*errs, ValidationError{Field: field, Code: "invalid_status_code", Message: fmt.Sprintf("field %q must be between 100 and 599", field)})
		return
	}
	if code < 100 || code > 599 {
		*errs = append(*errs, ValidationError{Field: field, Code: "invalid_status_code", Message: fmt.Sprintf("field %q must be between 100 and 599", field)})
	}
}

func requireTimestamp(payload map[string]any, field string, errs *ValidationErrors) {
	value, ok := payload[field].(string)
	if !ok || !rfc3339Pattern.MatchString(strings.TrimSpace(value)) {
		*errs = append(*errs, ValidationError{Field: field, Code: "invalid_rfc3339", Message: fmt.Sprintf("field %q must be RFC3339", field)})
	}
}

func requireService(payload map[string]any, errs *ValidationErrors) {
	value, ok := payload["service"]
	if !ok {
		*errs = append(*errs, ValidationError{Field: "service", Code: "missing_service", Message: "field \"service\" must be a non-empty string or object with name"})
		return
	}
	if text, ok := value.(string); ok && strings.TrimSpace(text) != "" {
		return
	}
	if service, ok := value.(map[string]any); ok {
		if name, ok := service["name"].(string); ok && strings.TrimSpace(name) != "" {
			return
		}
	}
	*errs = append(*errs, ValidationError{Field: "service", Code: "invalid_service", Message: "field \"service\" must be a non-empty string or object with name"})
}

func ValidateIngestEnvelopeMap(payload map[string]any, strict bool) error {
	errs := ValidationErrors{}

	// Validate required envelope fields
	requireString(payload, "api_version", "missing_api_version", &errs)
	if source, ok := payload["source"].(map[string]any); ok {
		requireString(source, "sdk", "missing_source_sdk", &errs)
		requireString(source, "service", "missing_source_service", &errs)
	} else {
		errs = append(errs, ValidationError{Field: "source", Code: "missing_source", Message: "field \"source\" must be an object with sdk and service"})
	}

	// Validate events array
	if events, ok := payload["events"].([]any); ok {
		for i, item := range events {
			event, ok := item.(map[string]any)
			if !ok {
				errs = append(errs, ValidationError{Field: fmt.Sprintf("events[%d]", i), Code: "invalid_event", Message: "event must be a JSON object"})
				continue
			}
			if eventErr := ValidateEventMap(event, strict); eventErr != nil {
				if validationErrs, ok := eventErr.(ValidationErrors); ok {
					for _, err := range validationErrs {
						err.Field = fmt.Sprintf("events[%d].%s", i, err.Field)
						errs = append(errs, err)
					}
				} else {
					errs = append(errs, ValidationError{Field: fmt.Sprintf("events[%d]", i), Code: "validation_error", Message: eventErr.Error()})
				}
			}
		}
	} else {
		errs = append(errs, ValidationError{Field: "events", Code: "missing_events", Message: "field \"events\" must be an array"})
	}

	if len(errs) == 0 {
		return nil
	}
	return errs
}

func validateAny(payload any, strict bool) error {
	switch typed := payload.(type) {
	case map[string]any:
		if _, ok := typed["events"]; ok {
			return ValidateIngestEnvelopeMap(typed, strict)
		}
		return ValidateEventMap(typed, strict)
	case []any:
		for _, item := range typed {
			event, ok := item.(map[string]any)
			if !ok {
				return ValidationErrors{{Field: "events", Code: "invalid_event", Message: "event array must contain JSON objects"}}
			}
			if err := ValidateEventMap(event, strict); err != nil {
				return err
			}
		}
		return nil
	default:
		return ValidationErrors{{Field: "payload", Code: "invalid_payload", Message: "payload must be a JSON object, array, wrapper, or NDJSON"}}
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}
