package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/ingest"
	processing "github.com/astraive/loza/collector/internal/processing"
	serverruntime "github.com/astraive/loza/collector/internal/server"
	"github.com/astraive/loza/collector/internal/validation"
	publichttp "github.com/astraive/loza/collector/server/http"
	speccontract "github.com/astraive/loza/spec/generated/go/contract"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// ingestRejectResponse builds a standard single-event rejection response.
func ingestRejectResponse(requestID, code, message string, retryable bool) ingest.Response {
	return ingest.Response{
		RequestID: requestID,
		Status:    ingest.StatusRejected,
		Rejected:  1,
		Error:     code,
		Reason:    code,
		Errors: []ingest.EventError{{
			Index:     0,
			Code:      code,
			Message:   message,
			Retryable: retryable,
		}},
	}
}

const (
	collectorOwnershipColumn   = "collector"
	environmentOwnershipColumn = "environment"
)

func isCanonicalCollectorRoute(r *http.Request) bool {
	return r.PathValue("collector") != ""
}

func canonicalCollectorScope(r *http.Request) (publichttp.AuthorizedCollector, bool) {
	if !isCanonicalCollectorRoute(r) {
		return publichttp.AuthorizedCollector{}, false
	}
	scope, ok := publichttp.AuthorizedCollectorFromContext(r.Context())
	if !ok || strings.TrimSpace(scope.Name) == "" {
		return publichttp.AuthorizedCollector{}, false
	}
	return scope, true
}

func rejectUnsupportedScopedOperation(w http.ResponseWriter, r *http.Request) bool {
	if !isCanonicalCollectorRoute(r) {
		ac := auth.GetAuthContext(r.Context())
		if ac == nil || len(ac.CollectorGrants) == 0 {
			return false
		}
	}
	writeJSON(w, http.StatusBadRequest, map[string]any{"error": "scoped_operation_unsupported"})
	return true
}

func stampAuthorizedOwnership(payload map[string]any, scope publichttp.AuthorizedCollector) (bool, *governanceError) {
	if value, exists := payload[collectorOwnershipColumn]; exists && value != scope.Name {
		return false, &governanceError{Code: "ownership_conflict", Message: "event collector conflicts with authorized collector"}
	}
	if value, exists := payload[environmentOwnershipColumn]; exists && value != scope.Environment {
		return false, &governanceError{Code: "ownership_conflict", Message: "event environment conflicts with authorized environment"}
	}
	modified := false
	if existing, exists := payload[collectorOwnershipColumn]; !exists || existing != scope.Name {
		payload[collectorOwnershipColumn] = scope.Name
		modified = true
	}
	if existing, exists := payload[environmentOwnershipColumn]; !exists || existing != scope.Environment {
		payload[environmentOwnershipColumn] = scope.Environment
		modified = true
	}
	return modified, nil
}

// ingestErrorStatus maps an error from ingest.ParseEvents to an HTTP status and
// rejection code. Oversized payloads are identified by error identity (via
// errors.Is), never by matching error-message text, so rewording the error in
// the ingest package cannot silently turn a 413 into a 400.
func ingestErrorStatus(err error) (int, string) {
	if errors.Is(err, ingest.ErrPayloadTooLarge) {
		return http.StatusRequestEntityTooLarge, "payload_too_large"
	}
	return http.StatusBadRequest, "invalid_request_payload"
}

func (s *collectorState) handleIngest(w http.ResponseWriter, r *http.Request) {
	s.metrics.requestsTotal.Add(1)
	requestID := newIngestRequestID()

	if s.config().rateLimitEnabled && !s.rateLimiter.Allow() {
		s.metrics.requestsLimited.Add(1)
		s.metrics.eventsRejected.Add(1)
		resp := ingestRejectResponse(requestID, "rate_limited", "collector rate limit exceeded", true)
		resp.RetryAfterMS = s.config().retryAfterMS()
		writeJSON(w, http.StatusTooManyRequests, resp)
		return
	}

	// Auth is handled by middleware (auth.Middleware + auth.RequirePermission).
	// When auth is disabled, middleware is not applied and requests pass through.

	_, scoped := canonicalCollectorScope(r)
	if isCanonicalCollectorRoute(r) && !scoped {
		s.metrics.eventsRejected.Add(1)
		writeJSON(w, http.StatusForbidden, ingestRejectResponse(requestID, "collector_scope_missing", "authorized collector scope is required", false))
		return
	}

	if !isSupportedIngestContentType(r.Header.Get("Content-Type")) {
		s.metrics.eventsRejected.Add(1)
		writeJSON(w, http.StatusUnsupportedMediaType, ingestRejectResponse(requestID,
			"unsupported_content_type",
			"content type must be application/json, application/x-ndjson, or application/ndjson",
			false))
		return
	}

	rawEvents, err := ingest.ParseEvents(r, s.config().maxBodyBytes)
	if err != nil {
		s.metrics.eventsRejected.Add(1)
		status, code := ingestErrorStatus(err)
		writeJSON(w, status, ingestRejectResponse(requestID, code, err.Error(), false))
		return
	}

	if len(rawEvents) == 0 {
		writeJSON(w, http.StatusBadRequest, ingestRejectResponse(requestID, "empty_event_payload", "empty event payload", false))
		return
	}

	if len(rawEvents) > s.config().maxEventsPerRequest {
		s.metrics.eventsRejected.Add(int64(len(rawEvents)))
		writeJSON(w, http.StatusRequestEntityTooLarge, ingestRejectResponse(requestID, "max_events_exceeded", "max events per request exceeded", false))
		return
	}

	// Enforce per-key event rate limit (MaxEventsPerMinute)
	if s.keyRateLimiter != nil {
		ac := auth.GetAuthContext(r.Context())
		if ac != nil && ac.MaxEventsPerMinute > 0 {
			if !s.keyRateLimiter.AllowEvents(ac.APIKeyID, ac.MaxEventsPerMinute, len(rawEvents)) {
				s.metrics.requestsLimited.Add(1)
				s.metrics.eventsRejected.Add(int64(len(rawEvents)))
				resp := ingestRejectResponse(requestID, "event_rate_limited", "event rate limit exceeded", true)
				resp.RetryAfterMS = s.config().retryAfterMS()
				writeJSON(w, http.StatusTooManyRequests, resp)
				return
			}
		}
	}

	totalBytes := int64(0)
	for _, raw := range rawEvents {
		totalBytes += int64(len(raw))
	}
	if gerr, release := s.acquireIngestCapacity(len(rawEvents), totalBytes); gerr != nil {
		s.metrics.requestsThrottled.Add(1)
		s.metrics.eventsRejected.Add(int64(len(rawEvents)))
		resp := ingestRejectResponse(requestID, gerr.Code, gerr.Message, gerr.Retryable)
		resp.Rejected = len(rawEvents)
		resp.RetryAfterMS = s.config().retryAfterMS()
		writeJSON(w, http.StatusTooManyRequests, resp)
		return
	} else {
		defer release()
	}

	type ingestOutcomeKind uint8
	const (
		outcomeAccepted ingestOutcomeKind = iota + 1
		outcomeDuplicate
		outcomeInvalid
		outcomeQuarantined
		outcomeRejected
	)
	type ingestEventOutcome struct {
		kind      ingestOutcomeKind
		eventID   string
		code      string
		message   string
		retryable bool
		raw       []byte
	}
	type preparedIngestEvent struct {
		index   int
		eventID string
		ev      *processing.ParsedEvent
	}

	cfg := s.config()
	limitsEnabled := s.limitsEnabled()
	schemaEnabled := s.schemaValidationEnabled()
	dedupeEnabled := s.dedupeEnabled()
	outcomes := make([]ingestEventOutcome, len(rawEvents))
	prepared := make([]preparedIngestEvent, 0, len(rawEvents))

	for i, raw := range rawEvents {
		ev, err := processing.ParseEventObject(raw)
		if err != nil {
			s.metrics.eventsInvalid.Add(1)
			outcomes[i] = ingestEventOutcome{
				kind:    outcomeInvalid,
				code:    "expected_json_object",
				message: "event payload must be a JSON object",
			}
			continue
		}

		eventID, _ := validation.ExtractStringPathFromMap(ev.Data, "event_id")
		if schemaEnabled {
			if reason, ok := s.validateEventContract(ev, cfg.schemaSchemaVersion, cfg.schemaEventVersion); ok {
				s.metrics.eventsInvalid.Add(1)
				outcomes[i] = ingestEventOutcome{
					kind:    outcomeInvalid,
					eventID: eventID,
					code:    reason,
					message: reason,
				}
				continue
			}
		}
		if gerr := s.prepareParsedEvent(r.Context(), ev, schemaEnabled); gerr != nil {
			s.metrics.eventsInvalid.Add(1)
			outcomes[i] = ingestEventOutcome{
				kind:    outcomeInvalid,
				eventID: eventID,
				code:    gerr.Code,
				message: gerr.Message,
			}
			continue
		}

		prepared = append(prepared, preparedIngestEvent{
			index:   i,
			eventID: eventID,
			ev:      ev,
		})
	}

	if cfg.reliabilityMode == "spool" || cfg.reliabilityMode == "hybrid" {
		type pendingSpoolEvent struct {
			ev          preparedIngestEvent
			raw         []byte
			dedupeValue string
			dedupeToken string
		}
		type spooledIngestEvent struct {
			pendingSpoolEvent
			pendingIdx int
		}
		type spoolBatchDup struct {
			ev         preparedIngestEvent
			pendingIdx int
		}
		isHybrid := cfg.reliabilityMode == "hybrid" && s.hybridQueueSink != nil
		pendingSpool := make([]pendingSpoolEvent, 0, len(prepared))
		var batchSeen map[string]int
		var batchDups []spoolBatchDup
		if dedupeEnabled {
			batchSeen = make(map[string]int, len(prepared))
		}

		for _, item := range prepared {
			wasDirty := item.ev.Dirty
			marshaled, err := item.ev.MarshalBytes()
			if err != nil {
				s.metrics.eventsRejected.Add(1)
				outcomes[item.index] = ingestEventOutcome{
					kind:      outcomeRejected,
					eventID:   item.eventID,
					code:      "event_rewrite_failed",
					message:   err.Error(),
					retryable: true,
				}
				continue
			}
			if wasDirty && limitsEnabled && cfg.maxEventBytes > 0 && int64(len(marshaled)) > cfg.maxEventBytes {
				s.metrics.eventsInvalid.Add(1)
				outcomes[item.index] = ingestEventOutcome{
					kind:    outcomeInvalid,
					eventID: item.eventID,
					code:    "event_too_large_after_governance",
					message: fmt.Sprintf("event exceeds max_event_bytes after collector governance (%d > %d)", len(marshaled), cfg.maxEventBytes),
				}
				continue
			}

			// For spool/hybrid mode, reserve at ingest time and commit only after
			// persistence succeeds so failed spool or hybrid queue writes release
			// the key and remain retryable.
			var (
				dedupeValue string
				dedupeToken string
			)
			if dedupeEnabled {
				if val, ok := validation.ExtractStringPathFromMap(item.ev.Data, cfg.dedupeKey); ok && strings.TrimSpace(val) != "" {
					if firstIdx, exists := batchSeen[val]; exists {
						batchDups = append(batchDups, spoolBatchDup{ev: item, pendingIdx: firstIdx})
						continue
					}
					status, token, err := s.reserveDedupe(r.Context(), val)
					if err != nil {
						s.metrics.eventsRejected.Add(1)
						outcomes[item.index] = ingestEventOutcome{
							kind:      outcomeRejected,
							eventID:   item.eventID,
							code:      "dedupe_unavailable",
							message:   err.Error(),
							retryable: true,
						}
						logJSON("error", "collector_dedupe_failed", map[string]any{"error": err.Error()})
						continue
					}
					switch status {
					case processing.DedupeDuplicate:
						s.metrics.eventsDeduped.Add(1)
						s.metrics.eventsAccepted.Add(1)
						outcomes[item.index] = ingestEventOutcome{
							kind:    outcomeDuplicate,
							eventID: item.eventID,
						}
						continue
					case processing.DedupeInFlight:
						s.metrics.eventsRejected.Add(1)
						outcomes[item.index] = ingestEventOutcome{
							kind:      outcomeRejected,
							eventID:   item.eventID,
							code:      "dedupe_in_flight",
							message:   processing.ErrDedupeInFlight.Error(),
							retryable: true,
						}
						logJSON("info", "collector_dedupe_in_flight", map[string]any{"event_id": item.eventID})
						continue
					case processing.DedupeReserved:
						dedupeValue = val
						dedupeToken = token
					}
				}
			}

			pendingIdx := len(pendingSpool)
			if batchSeen != nil && dedupeValue != "" {
				batchSeen[dedupeValue] = pendingIdx
			}
			pendingSpool = append(pendingSpool, pendingSpoolEvent{
				ev:          item,
				raw:         marshaled,
				dedupeValue: dedupeValue,
				dedupeToken: dedupeToken,
			})
		}

		pendingErr := make([]error, len(pendingSpool))
		pendingErrCode := make([]string, len(pendingSpool))
		spooled := make([]spooledIngestEvent, 0, len(pendingSpool))
		if len(pendingSpool) > 0 {
			batchPayloads := make([][]byte, len(pendingSpool))
			for k, pe := range pendingSpool {
				batchPayloads[k] = pe.raw
			}
			spoolErrs := s.appendAndEnqueueSpoolBatch(r.Context(), batchPayloads)
			for k, pe := range pendingSpool {
				if spoolErrs != nil && spoolErrs[k] != nil {
					s.releaseDedupe(r.Context(), pe.dedupeValue, pe.dedupeToken)
					pendingErr[k] = spoolErrs[k]
					pendingErrCode[k] = "spool_write_failed"
					s.metrics.eventsRejected.Add(1)
					outcomes[pe.ev.index] = ingestEventOutcome{
						kind:      outcomeRejected,
						eventID:   pe.ev.eventID,
						code:      "spool_write_failed",
						message:   spoolErrs[k].Error(),
						retryable: true,
					}
					if isDiskFullErr(spoolErrs[k]) {
						s.diskHealthy.Store(false)
					}
					logJSON("error", "collector_spool_write_failed", map[string]any{"error": spoolErrs[k].Error()})
					continue
				}
				if !isHybrid {
					s.commitDedupe(r.Context(), pe.dedupeValue, pe.dedupeToken)
					outcomes[pe.ev.index] = ingestEventOutcome{
						kind:    outcomeAccepted,
						eventID: pe.ev.eventID,
						raw:     pe.raw,
					}
					continue
				}
				spooled = append(spooled, spooledIngestEvent{
					pendingSpoolEvent: pe,
					pendingIdx:        k,
				})
			}
		}

		if isHybrid && len(spooled) > 0 {
			if bs, ok := s.hybridQueueSink.(collectorevent.BatchSink); ok {
				batchRaws := make([][]byte, len(spooled))
				for j, se := range spooled {
					batchRaws[j] = se.raw
				}
				if err := bs.WriteBatch(r.Context(), batchRaws); err != nil {
					for _, se := range spooled {
						s.releaseDedupe(r.Context(), se.dedupeValue, se.dedupeToken)
						pendingErr[se.pendingIdx] = err
						pendingErrCode[se.pendingIdx] = "hybrid_queue_failed"
						s.metrics.eventsRejected.Add(1)
						outcomes[se.ev.index] = ingestEventOutcome{
							kind:      outcomeRejected,
							eventID:   se.ev.eventID,
							code:      "hybrid_queue_failed",
							message:   err.Error(),
							retryable: true,
						}
					}
				} else {
					for _, se := range spooled {
						s.commitDedupe(r.Context(), se.dedupeValue, se.dedupeToken)
						outcomes[se.ev.index] = ingestEventOutcome{
							kind:    outcomeAccepted,
							eventID: se.ev.eventID,
							raw:     se.raw,
						}
					}
				}
			} else {
				for _, se := range spooled {
					if err := s.hybridQueueSink.WriteEvent(r.Context(), se.raw, nil); err != nil {
						s.releaseDedupe(r.Context(), se.dedupeValue, se.dedupeToken)
						pendingErr[se.pendingIdx] = err
						pendingErrCode[se.pendingIdx] = "hybrid_queue_failed"
						s.metrics.eventsRejected.Add(1)
						outcomes[se.ev.index] = ingestEventOutcome{
							kind:      outcomeRejected,
							eventID:   se.ev.eventID,
							code:      "hybrid_queue_failed",
							message:   err.Error(),
							retryable: true,
						}
						continue
					}
					s.commitDedupe(r.Context(), se.dedupeValue, se.dedupeToken)
					outcomes[se.ev.index] = ingestEventOutcome{
						kind:    outcomeAccepted,
						eventID: se.ev.eventID,
						raw:     se.raw,
					}
				}
			}
		}

		for _, dup := range batchDups {
			if err := pendingErr[dup.pendingIdx]; err != nil {
				s.metrics.eventsRejected.Add(1)
				outcomes[dup.ev.index] = ingestEventOutcome{
					kind:      outcomeRejected,
					eventID:   dup.ev.eventID,
					code:      pendingErrCode[dup.pendingIdx],
					message:   err.Error(),
					retryable: true,
				}
			} else {
				s.metrics.eventsDeduped.Add(1)
				s.metrics.eventsAccepted.Add(1)
				outcomes[dup.ev.index] = ingestEventOutcome{
					kind:    outcomeDuplicate,
					eventID: dup.ev.eventID,
				}
			}
		}
	} else if len(prepared) > 0 {
		// Direct or queue mode - processor handles batched parallel delivery with deduplication
		batchEvents := make([]*processing.ParsedEvent, len(prepared))
		for j, item := range prepared {
			if limitsEnabled && cfg.maxEventBytes > 0 {
				item.ev.MaxEventBytes = cfg.maxEventBytes
			}
			batchEvents[j] = item.ev
		}
		results, err := s.processParsedBatchWithProcessor(r.Context(), batchEvents)
		if err != nil {
			s.sinkHealthy.Store(false)
			logJSON("error", "collector_pipeline_not_initialized", map[string]any{"error": err.Error()})
			for _, item := range prepared {
				s.metrics.eventsRejected.Add(1)
				outcomes[item.index] = ingestEventOutcome{
					kind:      outcomeRejected,
					eventID:   item.eventID,
					code:      "pipeline_not_initialized",
					message:   err.Error(),
					retryable: true,
				}
			}
		} else {
			for j, item := range prepared {
				result := results[j]
				if failures := result.Outcome.FailureCount(); failures > 0 {
					s.metrics.sinkWriteErrors.Add(int64(failures))
				}
				if result.Deduped {
					s.metrics.eventsDeduped.Add(1)
					s.metrics.eventsAccepted.Add(1)
					outcomes[item.index] = ingestEventOutcome{
						kind:    outcomeDuplicate,
						eventID: item.eventID,
					}
					continue
				}
				if result.Quarantined {
					s.metrics.eventsInvalid.Add(1)
					message := "schema validation failed"
					if result.Err != nil {
						message = result.Err.Error()
					}
					outcomes[item.index] = ingestEventOutcome{
						kind:    outcomeQuarantined,
						eventID: item.eventID,
						code:    "schema_quarantined",
						message: message,
					}
					continue
				}
				if result.Invalid {
					s.metrics.eventsInvalid.Add(1)
					code := "schema_invalid"
					message := "schema validation failed"
					if result.Err != nil {
						message = result.Err.Error()
						if errors.Is(result.Err, processing.ErrEventTooLargeAfterGovernance) {
							code = "event_too_large_after_governance"
						}
					}
					outcomes[item.index] = ingestEventOutcome{
						kind:    outcomeInvalid,
						eventID: item.eventID,
						code:    code,
						message: message,
					}
					continue
				}
				if result.Err != nil {
					s.metrics.eventsRejected.Add(1)
					code := "delivery_failed"
					markSinkUnhealthy := true
					switch {
					case errors.Is(result.Err, processing.ErrDedupeInFlight):
						code = "dedupe_in_flight"
						markSinkUnhealthy = false
					case errors.Is(result.Err, processing.ErrDedupeUnavailable):
						code = "dedupe_unavailable"
					}
					outcomes[item.index] = ingestEventOutcome{
						kind:      outcomeRejected,
						eventID:   item.eventID,
						code:      code,
						message:   result.Err.Error(),
						retryable: true,
					}
					if markSinkUnhealthy {
						s.sinkHealthy.Store(false)
					}
					if code == "dedupe_in_flight" {
						logJSON("info", "collector_dedupe_in_flight", map[string]any{"event_id": item.eventID})
					} else if code == "dedupe_unavailable" {
						logJSON("error", "collector_dedupe_failed", map[string]any{"error": result.Err.Error()})
					} else if cfg.reliabilityMode == "queue" {
						logJSON("error", "collector_kafka_enqueue_failed", map[string]any{"error": result.Err.Error()})
					} else {
						logJSON("error", "collector_sink_write_failed", map[string]any{"error": result.Err.Error()})
					}
					continue
				}
				s.sinkHealthy.Store(true)
				outcomes[item.index] = ingestEventOutcome{
					kind:    outcomeAccepted,
					eventID: item.eventID,
					raw:     item.ev.Raw,
				}
			}
		}
	}

	resp := ingest.Response{RequestID: requestID}
	acceptedForCortex := make([][]byte, 0, len(rawEvents))
	for i, out := range outcomes {
		switch out.kind {
		case outcomeInvalid:
			resp.AddInvalid(i, out.eventID, out.code, out.message)
		case outcomeQuarantined:
			resp.AddQuarantined(i, out.eventID, out.code, out.message)
		case outcomeRejected:
			resp.AddRejected(i, out.eventID, out.code, out.message, out.retryable)
		case outcomeDuplicate:
			resp.AddDuplicate(i, out.eventID)
		case outcomeAccepted:
			resp.AddAccepted(i, out.eventID)
			s.metrics.eventsAccepted.Add(1)
			s.broadcastTail(out.raw)
			acceptedForCortex = append(acceptedForCortex, append([]byte(nil), out.raw...))
		}
	}

	s.forwardAcceptedToCortex(r.Context(), acceptedForCortex)

	resp.Finalize()
	writeJSON(w, ingestStatus(resp), resp)
}

// ingestStatus maps ingest outcome counts to an HTTP status code. A batch in
// which nothing was accepted must never report 202 (Accepted).
func ingestStatus(resp ingest.Response) int {
	return ingest.HTTPStatus(resp, http.StatusAccepted)
}

func (s *collectorState) validateEventContract(ev *processing.ParsedEvent, expectedSchemaVersion, expectedEventVersion string) (string, bool) {
	if !s.schemaValidationEnabled() {
		return "", false
	}
	if ev == nil || ev.Data == nil {
		return "invalid_json", true
	}
	payload := ev.Data
	if normalizeCanonicalAliases(payload) {
		ev.Dirty = true
	}
	if schemaVersion, _ := payload["schema_version"].(string); schemaVersion != "" && schemaVersion != expectedSchemaVersion {
		return "unsupported_schema_version", true
	}
	if eventVersion, _ := payload["event_version"].(string); eventVersion != "" && eventVersion != expectedEventVersion {
		return "unsupported_event_version", true
	}
	mode := strings.ToLower(strings.TrimSpace(s.config().schemaMode))
	if mode != "" && mode != "off" {
		strict := mode == "enforce"
		if err := speccontract.ValidateEventMap(payload, strict); err != nil {
			switch {
			case strings.Contains(err.Error(), "schema_version"):
				return "unsupported_schema_version", true
			case strings.Contains(err.Error(), "event_version"):
				return "unsupported_event_version", true
			default:
				return "schema_invalid", true
			}
		}
	}
	return "", false
}

// isDiskFullErr delegates to processing.IsDiskFullErr to avoid duplication.
func isDiskFullErr(err error) bool {
	return processing.IsDiskFullErr(err)
}

func newIngestRequestID() string {
	return fmt.Sprintf("ing_%d", time.Now().UTC().UnixNano())
}

func (c collectorConfig) retryAfterMS() int {
	if c.retryInitialBackoff > 0 {
		return int(c.retryInitialBackoff / time.Millisecond)
	}
	return 1000
}

func isSupportedIngestContentType(header string) bool {
	value := strings.TrimSpace(header)
	if value == "" {
		return true
	}
	mediaType, _, err := mime.ParseMediaType(value)
	if err != nil {
		return false
	}
	switch strings.ToLower(mediaType) {
	case "application/json", "application/x-ndjson", "application/ndjson":
		return true
	default:
		return false
	}
}

func (s *collectorState) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *collectorState) handleReady(w http.ResponseWriter, _ *http.Request) {
	if !s.isReady() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *collectorState) handleMetrics(w http.ResponseWriter, r *http.Request) {
	s.metricsHandler().ServeHTTP(w, r)
}

func (s *collectorState) handleWebSocketTicket(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !s.config().authEnabled {
		writeJSON(w, http.StatusOK, map[string]any{
			"ticket":             "",
			"expires_in_seconds": 0,
		})
		return
	}
	ac := auth.GetAuthContext(r.Context())
	if ac == nil {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "unauthorized"})
		return
	}
	if s.wsTickets == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "websocket_ticket_store_unavailable"})
		return
	}

	collector := strings.TrimSpace(r.PathValue("collector"))
	environment := strings.TrimSpace(r.Header.Get("X-Loza-Env"))
	if scope, ok := publichttp.AuthorizedCollectorFromContext(r.Context()); ok {
		if collector == "" {
			collector = strings.TrimSpace(scope.Name)
		}
		if environment == "" {
			environment = strings.TrimSpace(scope.Environment)
		}
	}
	if collector == "" {
		collector = strings.TrimSpace(s.config().authDefaultCollector)
	}

	ticket, expiresAt, err := s.wsTickets.Issue(ac, collector, environment)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "ticket_issue_failed"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ticket":             ticket,
		"expires_at":         expiresAt.Format(time.RFC3339Nano),
		"expires_in_seconds": int(s.wsTickets.TTL().Seconds()),
	})
}

func (s *collectorState) handleTail(w http.ResponseWriter, r *http.Request) {
	// Auth is handled by middleware.
	if isCanonicalCollectorRoute(r) {
		if _, scoped := canonicalCollectorScope(r); !scoped {
			writeJSON(w, http.StatusForbidden, map[string]any{"error": "collector_scope_missing"})
			return
		}
	}
	filters, err := serverruntime.ParseTailFilters(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	// Exempt long-lived NDJSON tail streams from the server's HTTP WriteTimeout
	// while keeping WriteTimeout active on non-streaming endpoints.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Time{})

	ch := make(chan []byte, 128)
	s.addTailSubscriber(ch)
	defer s.removeTailSubscriber(ch)

	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	bw := bufio.NewWriter(w)
	if history, err := s.queryTailHistory(r.Context(), filters); err != nil {
		return
	} else if err := streamHistoryToWriter(r.Context(), w, history); err != nil {
		return
	}
	flusher.Flush()
	for {
		select {
		case <-r.Context().Done():
			return
		case raw, ok := <-ch:
			if !ok {
				return
			}
			if !s.TailMatches(r.Context(), raw, filters) {
				continue
			}
			if err := writeNDJSONFrame(bw, raw); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func authorizedBatchScope(ctx context.Context) (publichttp.AuthorizedCollector, bool) {
	if scope, ok := publichttp.AuthorizedCollectorFromContext(ctx); ok && strings.TrimSpace(scope.Name) != "" {
		return scope, true
	}
	if scope, ok := auth.AuthorizedCollectorFromContext(ctx); ok && strings.TrimSpace(scope.Name) != "" {
		return publichttp.AuthorizedCollector{Name: scope.Name, Environment: scope.Environment}, true
	}
	return publichttp.AuthorizedCollector{}, false
}

func (s *collectorState) handleIngestBatch(ctx context.Context, rawEvents [][]byte) (ingest.Response, error) {
	var resp ingest.Response
	cfg := s.config()
	_, httpScoped := publichttp.AuthorizedCollectorFromContext(ctx)
	scope, scoped := authorizedBatchScope(ctx)

	if ac := auth.GetAuthContext(ctx); ac != nil {
		if !auth.HasIngestWritePermission(ac) {
			return resp, status.Error(codes.PermissionDenied, "insufficient permissions for ingestion")
		}
		explicitCollector := false
		if !scoped {
			if md, ok := metadata.FromIncomingContext(ctx); ok {
				if vals := md.Get("x-loza-collector"); len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
					scope.Name = strings.TrimSpace(vals[0])
					explicitCollector = true
				}
				if vals := md.Get("x-loza-env"); len(vals) > 0 {
					scope.Environment = strings.TrimSpace(vals[0])
				}
			}
			if scope.Name == "" {
				scope.Name = strings.TrimSpace(cfg.authDefaultCollector)
			}
		}
		if scoped || len(ac.CollectorGrants) > 0 || explicitCollector || (len(cfg.authCollectors) > 0 && strings.TrimSpace(cfg.authDefaultCollector) == "") {
			if !ac.AuthorizesCollector(scope.Name, scope.Environment, auth.PermEventsWrite) &&
				!ac.AuthorizesCollector(scope.Name, scope.Environment, auth.PermLogsWrite) {
				return resp, status.Error(codes.PermissionDenied, "collector scope not permitted for this key")
			}
			scoped = true
		}
	}
	if scoped {
		ctx = publichttp.WithAuthorizedCollector(ctx, scope.Name, scope.Environment)
	}

	// Per-key event rate limiting (when auth context is available)
	if s.keyRateLimiter != nil {
		ac := auth.GetAuthContext(ctx)
		if ac != nil && ac.MaxEventsPerMinute > 0 {
			if !s.keyRateLimiter.AllowEvents(ac.APIKeyID, ac.MaxEventsPerMinute, len(rawEvents)) {
				s.metrics.requestsLimited.Add(1)
				s.metrics.eventsRejected.Add(int64(len(rawEvents)))
				resp.Rejected = len(rawEvents)
				resp.Error = "rate_limited"
				resp.Reason = "rate_limited"
				resp.RetryAfterMS = s.config().retryAfterMS()
				resp.Finalize()
				return resp, fmt.Errorf("%w: key event rate limit exceeded", ingest.ErrRateLimited)
			}
		}
	}

	acceptedForCortex := make([][]byte, 0, len(rawEvents))
	totalBytes := int64(0)
	for _, raw := range rawEvents {
		totalBytes += int64(len(raw))
	}
	if gerr, release := s.acquireIngestCapacity(len(rawEvents), totalBytes); gerr != nil {
		s.metrics.requestsThrottled.Add(1)
		s.metrics.eventsRejected.Add(int64(len(rawEvents)))
		resp.Rejected = len(rawEvents)
		resp.Error = gerr.Code
		resp.Reason = gerr.Code
		resp.RetryAfterMS = s.config().retryAfterMS()
		resp.Finalize()
		return resp, fmt.Errorf("%w: %s", ingest.ErrCapacityExceeded, gerr.Message)
	} else {
		defer release()
	}

	if len(rawEvents) == 0 {
		resp.Status = ingest.StatusAccepted
		return resp, nil
	}

	limitsEnabled := s.limitsEnabled()
	schemaEnabled := s.schemaValidationEnabled()
	dedupeEnabled := s.dedupeEnabled()
	reliabilityMode := cfg.reliabilityMode
	spoolMode := reliabilityMode == "spool" || reliabilityMode == "hybrid"

	type pendingSpoolBatchEvent struct {
		index       int
		eventID     string
		raw         []byte
		dedupeValue string
		dedupeToken string
	}
	type spoolBatchDup struct {
		index      int
		eventID    string
		pendingIdx int
	}
	type pendingDirectBatchEvent struct {
		index   int
		eventID string
		ev      *processing.ParsedEvent
	}
	var pendingSpool []pendingSpoolBatchEvent
	var spoolBatchSeen map[string]int
	var spoolBatchDups []spoolBatchDup
	var pendingDirect []pendingDirectBatchEvent
	var directBatch []*processing.ParsedEvent
	if spoolMode {
		pendingSpool = make([]pendingSpoolBatchEvent, 0, len(rawEvents))
		if dedupeEnabled {
			spoolBatchSeen = make(map[string]int, len(rawEvents))
		}
	} else {
		pendingDirect = make([]pendingDirectBatchEvent, 0, len(rawEvents))
		directBatch = make([]*processing.ParsedEvent, 0, len(rawEvents))
	}

	for i, raw := range rawEvents {
		if len(raw) == 0 {
			s.metrics.eventsInvalid.Add(1)
			resp.AddInvalid(i, "", "empty_event", "event payload is empty")
			continue
		}

		ev, err := processing.ParseEventObject(raw)
		if err != nil {
			s.metrics.eventsInvalid.Add(1)
			resp.AddInvalid(i, "", "expected_json_object", "event payload must be a JSON object")
			continue
		}
		eventID, _ := validation.ExtractStringPathFromMap(ev.Data, "event_id")
		if schemaEnabled {
			if reason, ok := s.validateEventContract(ev, cfg.schemaSchemaVersion, cfg.schemaEventVersion); ok {
				s.metrics.eventsInvalid.Add(1)
				resp.AddInvalid(i, eventID, reason, reason)
				continue
			}
		}
		if gerr := s.prepareParsedEvent(ctx, ev, schemaEnabled); gerr != nil {
			s.metrics.eventsInvalid.Add(1)
			resp.AddInvalid(i, eventID, gerr.Code, gerr.Message)
			if gerr.Code == "ownership_conflict" && httpScoped {
				resp.Finalize()
				return resp, gerr
			}
			continue
		}

		if spoolMode {
			wasDirty := ev.Dirty
			marshaled, err := ev.MarshalBytes()
			if err != nil {
				s.metrics.eventsRejected.Add(1)
				resp.AddRejected(i, eventID, "event_rewrite_failed", err.Error(), true)
				continue
			}
			if wasDirty && limitsEnabled && cfg.maxEventBytes > 0 && int64(len(marshaled)) > cfg.maxEventBytes {
				s.metrics.eventsInvalid.Add(1)
				resp.AddInvalid(i, eventID, "event_too_large_after_governance",
					fmt.Sprintf("event exceeds max_event_bytes after collector governance (%d > %d)", len(marshaled), cfg.maxEventBytes))
				continue
			}

			var (
				dedupeValue string
				dedupeToken string
			)
			if dedupeEnabled {
				if val, ok := validation.ExtractStringPathFromMap(ev.Data, cfg.dedupeKey); ok && strings.TrimSpace(val) != "" {
					if firstIdx, exists := spoolBatchSeen[val]; exists {
						spoolBatchDups = append(spoolBatchDups, spoolBatchDup{
							index:      i,
							eventID:    eventID,
							pendingIdx: firstIdx,
						})
						continue
					}
					status, token, err := s.reserveDedupe(ctx, val)
					if err != nil {
						s.metrics.eventsRejected.Add(1)
						resp.AddRejected(i, eventID, "dedupe_unavailable", err.Error(), true)
						logJSON("error", "collector_dedupe_failed", map[string]any{"error": err.Error()})
						continue
					}
					switch status {
					case processing.DedupeDuplicate:
						s.metrics.eventsAccepted.Add(1)
						s.metrics.eventsDeduped.Add(1)
						resp.AddDuplicate(i, eventID)
						continue
					case processing.DedupeInFlight:
						s.metrics.eventsRejected.Add(1)
						resp.AddRejected(i, eventID, "dedupe_in_flight", processing.ErrDedupeInFlight.Error(), true)
						logJSON("info", "collector_dedupe_in_flight", map[string]any{"event_id": eventID})
						continue
					case processing.DedupeReserved:
						dedupeValue = val
						dedupeToken = token
					}
				}
			}

			pendingIdx := len(pendingSpool)
			if spoolBatchSeen != nil && dedupeValue != "" {
				spoolBatchSeen[dedupeValue] = pendingIdx
			}
			pendingSpool = append(pendingSpool, pendingSpoolBatchEvent{
				index:       i,
				eventID:     eventID,
				raw:         marshaled,
				dedupeValue: dedupeValue,
				dedupeToken: dedupeToken,
			})
		} else {
			if limitsEnabled && cfg.maxEventBytes > 0 {
				ev.MaxEventBytes = cfg.maxEventBytes
			}
			pendingDirect = append(pendingDirect, pendingDirectBatchEvent{
				index:   i,
				eventID: eventID,
				ev:      ev,
			})
			directBatch = append(directBatch, ev)
		}
	}

	if len(pendingSpool) > 0 {
		batchPayloads := make([][]byte, len(pendingSpool))
		for k, p := range pendingSpool {
			batchPayloads[k] = p.raw
		}
		pendingErr := make([]error, len(pendingSpool))
		pendingErrCode := make([]string, len(pendingSpool))
		spoolErrs := s.appendAndEnqueueSpoolBatch(ctx, batchPayloads)
		for k, p := range pendingSpool {
			if spoolErrs != nil && spoolErrs[k] != nil {
				s.releaseDedupe(ctx, p.dedupeValue, p.dedupeToken)
				pendingErr[k] = spoolErrs[k]
				pendingErrCode[k] = "spool_write_failed"
				s.metrics.eventsRejected.Add(1)
				resp.AddRejected(p.index, p.eventID, "spool_write_failed", spoolErrs[k].Error(), true)
				if isDiskFullErr(spoolErrs[k]) {
					s.diskHealthy.Store(false)
				}
				logJSON("error", "collector_spool_write_failed", map[string]any{"error": spoolErrs[k].Error()})
				continue
			}
			if reliabilityMode == "hybrid" && s.hybridQueueSink != nil {
				if err := s.hybridQueueSink.WriteEvent(ctx, p.raw, nil); err != nil {
					s.releaseDedupe(ctx, p.dedupeValue, p.dedupeToken)
					pendingErr[k] = err
					pendingErrCode[k] = "hybrid_queue_failed"
					s.metrics.eventsRejected.Add(1)
					resp.AddRejected(p.index, p.eventID, "hybrid_queue_failed", err.Error(), true)
					logJSON("error", "collector_hybrid_queue_failed", map[string]any{"error": err.Error()})
					continue
				}
			}
			s.commitDedupe(ctx, p.dedupeValue, p.dedupeToken)
			resp.AddAccepted(p.index, p.eventID)
			s.metrics.eventsAccepted.Add(1)
			s.broadcastTail(p.raw)
			acceptedForCortex = append(acceptedForCortex, append([]byte(nil), p.raw...))
		}
		for _, dup := range spoolBatchDups {
			if err := pendingErr[dup.pendingIdx]; err != nil {
				s.metrics.eventsRejected.Add(1)
				resp.AddRejected(dup.index, dup.eventID, pendingErrCode[dup.pendingIdx], err.Error(), true)
			} else {
				s.metrics.eventsAccepted.Add(1)
				s.metrics.eventsDeduped.Add(1)
				resp.AddDuplicate(dup.index, dup.eventID)
			}
		}
	} else if len(pendingDirect) > 0 {
		results, initErr := s.processParsedBatchWithProcessor(ctx, directBatch)
		if initErr != nil {
			s.sinkHealthy.Store(false)
			logJSON("error", "collector_pipeline_not_initialized", map[string]any{"error": initErr.Error()})
		}
		for k, p := range pendingDirect {
			if initErr != nil {
				s.metrics.eventsRejected.Add(1)
				resp.AddRejected(p.index, p.eventID, "pipeline_not_initialized", initErr.Error(), true)
				continue
			}
			result := results[k]
			if failures := result.Outcome.FailureCount(); failures > 0 {
				s.metrics.sinkWriteErrors.Add(int64(failures))
			}
			if result.Deduped {
				s.metrics.eventsDeduped.Add(1)
				s.metrics.eventsAccepted.Add(1)
				resp.AddDuplicate(p.index, p.eventID)
				continue
			}
			if result.Quarantined {
				s.metrics.eventsInvalid.Add(1)
				message := "schema validation failed"
				if result.Err != nil {
					message = result.Err.Error()
				}
				resp.AddQuarantined(p.index, p.eventID, "schema_quarantined", message)
				continue
			}
			if result.Invalid {
				s.metrics.eventsInvalid.Add(1)
				code := "schema_invalid"
				message := "schema validation failed"
				if result.Err != nil {
					message = result.Err.Error()
					if errors.Is(result.Err, processing.ErrEventTooLargeAfterGovernance) {
						code = "event_too_large_after_governance"
					}
				}
				resp.AddInvalid(p.index, p.eventID, code, message)
				continue
			}
			if result.Err != nil {
				s.metrics.eventsRejected.Add(1)
				code := "delivery_failed"
				markSinkUnhealthy := true
				switch {
				case errors.Is(result.Err, processing.ErrDedupeInFlight):
					code = "dedupe_in_flight"
					markSinkUnhealthy = false
				case errors.Is(result.Err, processing.ErrDedupeUnavailable):
					code = "dedupe_unavailable"
				}
				resp.AddRejected(p.index, p.eventID, code, result.Err.Error(), true)
				if markSinkUnhealthy {
					s.sinkHealthy.Store(false)
				}
				if code == "dedupe_in_flight" {
					logJSON("info", "collector_dedupe_in_flight", map[string]any{"event_id": p.eventID})
				} else if code == "dedupe_unavailable" {
					logJSON("error", "collector_dedupe_failed", map[string]any{"error": result.Err.Error()})
				} else if cfg.reliabilityMode == "queue" {
					logJSON("error", "collector_kafka_enqueue_failed", map[string]any{"error": result.Err.Error()})
				} else {
					logJSON("error", "collector_sink_write_failed", map[string]any{"error": result.Err.Error()})
				}
				continue
			}
			s.sinkHealthy.Store(true)
			resp.AddAccepted(p.index, p.eventID)
			s.metrics.eventsAccepted.Add(1)
			s.broadcastTail(p.ev.Raw)
			acceptedForCortex = append(acceptedForCortex, append([]byte(nil), p.ev.Raw...))
		}
	}

	if len(resp.Acks) > 1 {
		sort.Slice(resp.Acks, func(i, j int) bool { return resp.Acks[i].Index < resp.Acks[j].Index })
	}
	if len(resp.Errors) > 1 {
		sort.Slice(resp.Errors, func(i, j int) bool { return resp.Errors[i].Index < resp.Errors[j].Index })
	}
	s.forwardAcceptedToCortex(ctx, acceptedForCortex)

	resp.Finalize()
	return resp, nil
}

func (s *collectorState) addTailSubscriber(ch chan []byte) {
	s.tailMu.Lock()
	defer s.tailMu.Unlock()
	if s.tailSubscribers == nil {
		s.tailSubscribers = make(map[chan []byte]struct{})
	}
	s.tailSubscribers[ch] = struct{}{}
}

func (s *collectorState) removeTailSubscriber(ch chan []byte) {
	s.tailMu.Lock()
	defer s.tailMu.Unlock()
	if s.tailSubscribers == nil {
		return
	}
	if _, ok := s.tailSubscribers[ch]; !ok {
		return
	}
	delete(s.tailSubscribers, ch)
	close(ch)
}

func (s *collectorState) broadcastTail(raw []byte) {
	s.tailMu.RLock()
	defer s.tailMu.RUnlock()
	if len(s.tailSubscribers) == 0 {
		return
	}

	cp := append([]byte(nil), raw...)
	for ch := range s.tailSubscribers {
		select {
		case ch <- cp:
		default:
		}
	}
}
